# RaftKV

基于 Raft 共识协议的分布式 Key-Value 存储原型。软件工程课程项目实践，个人项目。

## 当前状态

2026-12-09：W1–W8 已完成。Raft 侧具备选举、日志复制、WAL 持久化、快照与 InstallSnapshot；KV 侧提供 `PUT/GET/DELETE` 与列表接口，读写都经 Raft 日志提交，支持 `clientId + requestId` 会话去重和 Leader 重定向提示。测试覆盖 3/5 节点、故障切换、网络分区、丢包/延迟、随机杀节点、全集群重启、5000 次操作线性一致性检查与性能基线。W8 已提供 Docker Compose、Web 控制台、配置中心示例与一键演示脚本。

测试与验收结果见 [测试报告](docs/测试报告.md)，问题定位见 [问题解决记录](docs/问题解决记录.md)，进度与里程碑见 [项目进度计划](docs/项目进度计划.md)。

## Docker 一键部署（推荐演示）

要求：Docker 与 Compose 插件（`docker compose`）。

```bash
make up            # 构建镜像并启动 n1～n3，映射 127.0.0.1:8001～8003
# 浏览器打开 http://127.0.0.1:8001/
make down          # 停止集群
make docker-reset  # 停止并删除数据卷
```

- 控制台可打开任意节点；写请求遇到非 Leader 会自动重定向。
- 从 Follower 页面点击“终止当前 Leader”，观察 2 秒内自动切换、数据不丢。
- 重新启动被终止的节点：`docker compose -f deploy/docker-compose.yml start n2`。
- 演示模式才启用 `/admin/*`，Compose 只绑定 `127.0.0.1`，不要暴露到公网。

> 本机缺少 Compose 插件时，`make up` 会失败；请安装 Docker Compose 插件，或使用下面的本地多进程方式。Dockerfile 与 Compose 文件已提供，镜像构建依赖外部镜像仓库。

## 本地快速开始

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

`make start` 会以演示模式启动节点（启用 `/admin/kill`），只监听本机。单节点运行：

```bash
make build
./bin/raftkv -config configs/node1.json -enable-admin
```

重试去重使用请求头 `X-Client-ID` 与 `X-Request-ID`：客户端重试时必须复用同一组值，服务端在 Apply 阶段识别重复请求并返回首次结果。GET 单键是经 Raft 提交的线性一致读；`GET /kv` 列表读取本节点已应用状态，供控制台展示，不作为线性一致读验收项。key 支持 `/`，例如 `config/demo`。

## 10 分钟快速上手

1. 执行 `make up`（Docker）或 `make start`（本地），等待集群就绪。
2. 浏览器打开 <http://127.0.0.1:8001/>，确认页面显示角色、任期与 Leader。
3. 在“数据管理”写入 key `course`，value `software engineering`，点击读取确认。
4. 打开另一个节点的控制台（如 <http://127.0.0.1:8002/>），点击“终止当前 Leader”。
5. 等待约 2 秒刷新状态，确认出现新 Leader，key 仍然存在。
6. 可选：启动配置中心示例，修改 `config/demo` 观察热更新：

```bash
go run ./examples/configcenter -addr http://127.0.0.1:8001 -key config/demo
```

示例会自动跟随 `leaderAddr` 重试；在控制台写入 `config/demo` 后，示例日志会打印新值。

## 目录结构

```text
cmd/raftkv/          节点入口：配置、RPC、HTTP、优雅退出
internal/api/        HTTP API、Web 控制台静态资源（go:embed）
internal/kv/         KV 状态机、会话去重、请求等待
internal/raft/       选举、日志复制、提交、WAL、快照
internal/transport/  RPC 消息、内存网络、net/rpc 传输
internal/testcluster/ N 节点测试集群脚手架
configs/             本地 3 节点配置
deploy/              Dockerfile、Compose、容器内配置
examples/            配置中心示例
test/                集成、混沌、线性一致性、性能测试
scripts/             启停、重置、演示、性能基线脚本
docs/                规划书、进度计划、测试报告、周报等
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
| `make up` / `make down` | Docker Compose 启动 / 停止 |
| `make docker-reset` | 停止并删除 Docker 数据卷 |
| `make demo` | 启动 Docker 集群并打印控制台入口 |
| `./scripts/bench.sh` | 运行性能基线并保存原始输出到 `docs/assets/` |

## 开发约定

- 每个里程碑结束打 tag，并写当周周报。
- 核心状态由单一互斥锁保护，持锁期间不做网络调用。
- 提交前运行 `make race`，race 告警按缺陷处理。
- 提交信息使用约定式格式，例如 `feat(raft): implement leader election`。

## 边界

本项目是教学型原型，默认只监听本机或受信内网，不提供 TLS、鉴权与审计；`/admin/*` 仅在演示模式启用，请勿暴露到公网。
