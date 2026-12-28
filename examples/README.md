# superstep 实战案例集

建议按由浅入深的顺序依次运行和阅读这 6 个案例，每个案例都聚焦一个核心概念，全部可直接用 `go run` 运行：

| 顺序 | 目录 | 核心主题 | 运行命令 |
|---|---|---|---|
| 1 | `serial/` | **串行流水线入门**：理解“有向边 = EphemeralValue 通道”与每拍 1 节点的执行过程 | `go run ./examples/serial` |
| 2 | `cycle/` | **带环状态机与条件路由**：理解 Agent 循环本质（规划 → 执行 → 观察 → 再规划）与 `MaxSteps` 防死循环 | `go run ./examples/cycle` |
| 3 | `mapreduce/` | **动态扇出 Map-Reduce**：理解 `Send` 动态派发、`WithMaxConcurrency` 并发限流与 `Reducer` 确定性归并 | `go run ./examples/mapreduce` |
| 4 | `approval/` | **并行检查 + Barrier + 人工审批**：理解扇出/扇入汇聚、洋葱中间件与动态 `Interrupt / Resume` | `go run ./examples/approval` |
| 5 | `timetravel/` | **磁盘持久化与时间旅行**：理解 `FileSaver` 跨进程恢复、`GetStateHistory` 与 `UpdateState` 分叉重跑 | `go run ./examples/timetravel` |
| 6 | `retry/` | **两层容错机制**：理解节点级 `RetryPolicy` 指数退避重试 + 超步级 `PendingWrites` 兄弟节点不重跑 | `go run ./examples/retry` |
