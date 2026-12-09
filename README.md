# RaftKV

基于 Raft 共识协议的分布式 Key-Value 存储原型。软件工程课程项目实践，个人项目。

## 当前状态

2026-12-09：W1–W5 已完成。节点配置、net/rpc 传输、测试集群、随机超时选举、心跳、任期/投票持久化、日志复制、冲突回退、commitIndex 推进、新 Leader no-op、Apply 通道均已实现；日志使用"长度 + 负载 + CRC32"的 WAL 追加写并 fsync，启动时扫描并截断不完整尾部，冲突截断也会持久化。快照支持阈值触发、状态机 `Snapshot/Restore`、日志与 WAL 前缀压缩、快照文件原子写、重启加载快照，以及通过 InstallSnapshot 帮助滞后节点追赶。3 节点集群可自动选举与复制，`kill -9` Leader 后新 Leader 继承日志；崩溃节点重启后可从磁盘恢复。快照目前通过测试用状态机验证，主程序会在 W6 接入 KV 状态机后启用；KV API 尚未实现。

进度与里程碑见 [项目进度计划](docs/项目进度计划.md)，需求与设计见 [项目规划书](docs/项目规划书.md)。

## 快速开始

要求：Go 1.22+。

```bash
make build
make test
make start        # 启动 3 个节点（8001～8003），等待 /healthz 就绪
curl http://127.0.0.1:8001/status   # role / term / leader
make stop
```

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

## 开发约定

- 每个里程碑结束打 tag，并写当周周报。
- 核心状态由单一互斥锁保护，持锁期间不做网络调用。
- 提交前运行 `make race`，race 告警按缺陷处理。
- 提交信息使用约定式格式，例如 `feat(raft): implement leader election`。

## 边界

本项目是教学型原型，默认只监听本机或受信内网，不提供 TLS、鉴权与审计，请勿暴露到公网。
