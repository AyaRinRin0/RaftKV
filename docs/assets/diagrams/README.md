# 图表源文件

本目录保存可编辑的 PlantUML 源文件：

| 文件 | 内容 |
| --- | --- |
| `architecture.puml` | 总体分层架构 |
| `raft-state.puml` | Raft 角色状态转换 |
| `write-path.puml` | 写请求时序 |
| `deployment.puml` | 部署视图 |

导出图片（需安装 PlantUML）：

```bash
plantuml -tpng *.puml
plantuml -tsvg *.puml
```

提交时同时保留 `.puml` 源文件与导出的 PNG/SVG。
