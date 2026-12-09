# RaftKV

基于 Raft 共识协议的分布式 Key-Value 存储原型。软件工程课程项目实践，个人项目。

## 当前状态

2026-12-09：W1–W7 已完成。Raft 侧具备选举、日志复制、WAL 持久化、快照与 InstallSnapshot；KV 侧提供 `PUT/GET/DELETE` 与列表接口，读写都经 Raft 日志提交，支持 `clientId + requestId` 会话去重和 Leader 重定向提示。测试覆盖 3/5 节点、故障切换、网络分区、丢包/延迟、随机杀节点、全集群重启、5000 次操作线性一致性检查与性能基线。Web 控制台、Docker Compose 与配置中心示例（W8）尚未实现。

测试与验收结果见 [测试报告](docs/测试报告.md)，问题定位见 [问题解决记录](docs/问题解决记录.md)。

进度与里程碑见 [项目进度计划](docs/项目进度计划.md)，需求与设计见 [项目规划书](docs/项目规划书.md)。

## 快速开始

要求：Go 1.22+。

```bash
make build
make test
make start        # 启动 3 个节点（8001～8003），等待 /healthz 就绪
curl http://127.0.0.1:8001/status   # role / term / leader

# 写请求发到任意节点；非 Leader 会返回 503 和 leaderAddr
curl -X PUT http://127.0.0.1:8001/kv/course \
  -H 'Content-Type: application/json' \
  -d '{"value":"software engineering"}'
curl http://127.0.0.1:8001/kv/course
curl http://127.0.0.1:8001/kv

make stop
```

重试去重使用请求头 `X-Client-ID` 与 `X-Request-ID`：客户端重试时必须复用同一组值，服务端在 Apply 阶段识别重复请求并返回首次结果。GET 单键是经 Raft 提交的线性一致读；`GET /kv` 列表读取本节点已应用状态，供控制台展示，不作为线性一致读验收项。

单节点运行：

```bash
make build
./bin/raftkv -config configs/node1.json
```

## 目录结构

```text
cmd/raftkv/          节点入口：加载配置、启动 HTTP 服务、优雅退出
internal/config/     节点配置解析与校验
internal/api/        HTTP 路由与占位接口
internal/raft/       选举、日志复制、提交、WAL 持久化
internal/transport/  RPC 消息结构、Transport 接口、内存网络（测试用）、net/rpc 传输
internal/testcluster/ N 节点测试集群脚手架
configs/             node1~node3 配置
scripts/             启停与重置脚本
docs/                规划书、进度计划、汇报材料
```

## 常用命令

| 命令 | 说明 |
| --- | --- |
| `make build` | 构建 `bin/raftkv` |
| `make test` | 运行全部测试 |
| `make race` | 开启 race detector 运行测试 |
| `make fmt` / `make vet` | 格式化 / 静态检查 |
| `make start` / `make stop` | 启动 / 停止本地 3 节点集群 |
| `make reset` | 停止并清理 `data/` |
| `make clean` | 清理构建与运行数据 |
| `./scripts/bench.sh` | 运行性能基线并保存原始输出到 `docs/assets/` |

## 开发约定

- 每个里程碑结束打 tag，并写当周周报。
- 核心状态由单一互斥锁保护，持锁期间不做网络调用。
- 提交前运行 `make race`，race 告警按缺陷处理。
- 提交信息使用约定式格式，例如 `feat(raft): implement leader election`。

## 边界

本项目是教学型原型，默认只监听本机或受信内网，不提供 TLS、鉴权与审计，请勿暴露到公网。
