const clientID = (crypto.randomUUID && crypto.randomUUID()) || `client-${Date.now()}-${Math.random()}`;
let requestSeq = 1;
let status = null;

const $ = (id) => document.getElementById(id);

// encodeKey keeps "/" as a path separator while escaping other characters.
function encodeKey(key) {
  return key.split("/").map(encodeURIComponent).join("/");
}

function log(message) {
  const el = $("log");
  const line = `[${new Date().toLocaleTimeString()}] ${message}`;
  el.textContent = `${line}\n${el.textContent}`;
}

async function readJSON(response) {
  const text = await response.text();
  if (!text) return {};
  try { return JSON.parse(text); } catch { return {}; }
}

// request retries a 503 not-leader response against leaderAddr, reusing the
// same clientId/requestId so the server's session dedup applies.
async function request(path, method = "GET", payload) {
  const requestId = requestSeq++;
  const headers = {
    "X-Client-ID": clientID,
    "X-Request-ID": String(requestId),
  };
  let body;
  if (payload !== undefined) {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(payload);
  }

  let response = await fetch(path, { method, headers, body });
  let data = await readJSON(response);

  if (response.status === 503 && data.leaderAddr) {
    const url = `http://${data.leaderAddr}${path}`;
    response = await fetch(url, { method, headers, body });
    data = await readJSON(response);
  }
  return { response, data };
}

async function refreshStatus() {
  try {
    const response = await fetch("/status");
    status = await response.json();

    $("stNode").textContent = status.node;
    $("stRole").textContent = status.role;
    $("stTerm").textContent = status.term;
    $("stLeader").textContent = status.leader || "-";
    $("stCommit").textContent = status.commitIndex;
    $("stLastLog").textContent = status.lastLogIndex;
    $("stBase").textContent = status.baseIndex;
    $("stSnapshot").textContent = status.lastSnapshotIndex;

    $("nodeBadge").textContent = `${status.node} · ${status.role} · term ${status.term}`;
    $("leaderHint").textContent = status.leaderAddr
      ? `当前 Leader：${status.leader}（${status.leaderAddr}）`
      : "当前没有已知 Leader，请等待选举。";
    $("killLeader").disabled = !status.leaderAddr || status.role === "leader";

    const peerBox = $("peers");
    peerBox.textContent = "";
    for (const peer of status.peers || []) {
      const badge = document.createElement("span");
      const state = !peer.known ? "unknown" : (peer.reachable ? "ok" : "bad");
      const label = !peer.known ? "未知" : (peer.reachable ? "可达" : "不可达");
      badge.className = `peer ${state}`;
      badge.textContent = `${peer.id} · ${label}`;
      peerBox.appendChild(badge);
    }
  } catch (err) {
    $("nodeBadge").textContent = "节点不可达";
    log(`刷新状态失败：${err.message}`);
  }
}

async function refreshKeys() {
  const prefix = $("prefix").value.trim();
  const path = prefix ? `/kv?prefix=${encodeURIComponent(prefix)}` : "/kv";
  try {
    const { response, data } = await request(path);
    if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
    renderKeys(data.keys || []);
  } catch (err) {
    log(`刷新 key 失败：${err.message}`);
  }
}

function renderKeys(keys) {
  const tbody = $("keys");
  tbody.textContent = "";
  if (!keys.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = 2;
    cell.textContent = "暂无 key";
    cell.className = "hint";
    row.appendChild(cell);
    tbody.appendChild(row);
    return;
  }
  for (const key of keys) {
    const row = document.createElement("tr");
    const name = document.createElement("td");
    name.textContent = key;
    const actions = document.createElement("td");

    const load = document.createElement("button");
    load.textContent = "读取";
    load.className = "secondary";
    load.onclick = () => loadValue(key);

    const remove = document.createElement("button");
    remove.textContent = "删除";
    remove.className = "delete";
    remove.onclick = () => deleteKey(key);

    actions.append(load, remove);
    row.append(name, actions);
    tbody.appendChild(row);
  }
}

async function loadValue(key) {
  try {
    const { response, data } = await request(`/kv/${encodeKey(key)}`);
    if (response.status === 404) {
      $("key").value = key;
      $("value").value = "";
      log(`${key} 不存在`);
      return;
    }
    if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
    $("key").value = key;
    $("value").value = data.value ?? "";
    log(`读取 ${key} = ${data.value ?? ""}（index ${data.index}）`);
  } catch (err) {
    log(`读取失败：${err.message}`);
  }
}

async function saveKey() {
  const key = $("key").value.trim();
  if (!key) { log("请填写 key"); return; }
  try {
    const { response, data } = await request(`/kv/${encodeKey(key)}`, "PUT", { value: $("value").value });
    if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
    log(`写入 ${key} 成功（index ${data.index}）`);
    refreshKeys();
  } catch (err) {
    log(`写入失败：${err.message}`);
  }
}

async function deleteKey(key) {
  try {
    const { response, data } = await request(`/kv/${encodeKey(key)}`, "DELETE");
    if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
    log(`删除 ${key} 成功（index ${data.index}）`);
    refreshKeys();
  } catch (err) {
    log(`删除失败：${err.message}`);
  }
}

async function killLeader() {
  if (!status || !status.leaderAddr) {
    log("没有已知 Leader 地址");
    return;
  }
  const url = `http://${status.leaderAddr}/admin/kill`;
  log(`请求终止 Leader ${status.leader}（${status.leaderAddr}）`);
  try {
    const response = await fetch(url, { method: "POST" });
    if (!response.ok) {
      log(`终止失败：HTTP ${response.status}（目标节点是否启用了 admin？）`);
      return;
    }
    log("终止请求已发送，等待新 Leader…");
    setTimeout(refreshStatus, 800);
    setTimeout(refreshStatus, 1800);
  } catch (err) {
    log(`终止请求失败：${err.message}`);
  }
}

$("refresh").onclick = refreshKeys;
$("save").onclick = saveKey;
$("killLeader").onclick = killLeader;
$("prefix").addEventListener("keydown", (event) => {
  if (event.key === "Enter") refreshKeys();
});

refreshStatus();
refreshKeys();
setInterval(refreshStatus, 2000);
setInterval(refreshKeys, 4000);
