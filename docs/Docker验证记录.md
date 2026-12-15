# Docker 验证记录

| 项目 | 基于 Raft 协议的分布式 Key-Value 数据库原型 |
| --- | --- |
| 记录日期 | 2026 年 12 月 15 日 |
| 当前状态 | Dockerfile/Compose/配置已准备；本地模式已验证；**容器内运行待可用环境补测** |

---

## 1 已完成的静态检查

| 检查 | 结果 |
| --- | --- |
| `deploy/Dockerfile` 多阶段构建 | 已编写：Go 编译 + Alpine 运行 |
| `deploy/docker-compose.yml` | YAML 解析校验通过 |
| `deploy/configs/node1~3.json` | 配置校验测试通过；绑定 0.0.0.0，RPC 使用服务名 |
| `make up/down/demo` | Makefile 已提供 |
| 本地 3/5 节点 | 已实测通过 |

---

## 2 当前环境限制

2026-12-09 尝试：

```bash
docker build -f deploy/Dockerfile -t raftkv:local .
# Get "https://registry-1.docker.io/v2/": context deadline exceeded

docker compose version
# docker: unknown command: docker compose
```

结论：当前 WSL2 环境缺少 Compose 插件，且访问 Docker Hub 超时；镜像构建与 Compose 运行未完成。该限制与代码无关，需要在具备网络与 Compose 插件的环境补测。

---

## 3 待补测步骤

在可用环境执行并记录：

```bash
docker compose version
make up
```

| 步骤 | 预期 | 实际 | 截图/日志 |
| --- | --- | --- | --- |
| 镜像构建 | 成功生成 `raftkv:local` | 【填写】 | 【填写】 |
| `make up` 启动 n1～n3 | 3 个容器运行，健康检查通过 | 【填写】 | 【填写】 |
| `curl http://127.0.0.1:8001/status` | 返回角色/任期/Leader | 【填写】 | 【填写】 |
| 打开控制台 | 页面正常，写入/读取成功 | 【填写】 | 【填写】 |
| 从 Follower 页面终止 Leader | 约 1～2 秒出现新 Leader，数据保留 | 【填写】 | 【填写】 |
| `docker compose -f deploy/docker-compose.yml start n2` | 节点重新加入 | 【填写】 | 【填写】 |
| `make down` / `make docker-reset` | 正常停止/清理 | 【填写】 | 【填写】 |

---

## 4 备注

- 本地模式（`make start` / `make start5`）已通过完整功能与故障切换验证；
- Compose 只映射 `127.0.0.1:8001～8003`，管理接口仅演示模式启用；
- 若提交前仍无法完成容器实测，需在测试报告中明确注明“Docker 配置已提供，受环境限制未实测”，并在 A-08/A-10 说明采用本地模式验证。
