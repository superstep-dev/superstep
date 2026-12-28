# superstep

一个**零外部依赖**（纯 Go 标准库）的 **Pregel / BSP（整体同步并行）状态图执行引擎**。

`superstep` 是三层生态中的最底层运行时（`superstep` → `stepgraph` → `stepagent`）：
- **`superstep`**（本项目）：通用状态通道图引擎，不绑定任何 LLM 或 Agent 概念；
- **`stepgraph`**（上层）：对标 LangGraph，将 `StateGraph` / 边 / 条件边编译到 `superstep` 上执行；
- **`stepagent`**（应用层）：对标 LangChain，基于 `stepgraph` 提供模型、工具、记忆与开箱即用的 Agent 能力。

---

## 核心概念：如何理解 Superstep（超步）？

可以把 **Superstep（超步）** 理解成乐队指挥打的**一拍**，或者回合制游戏里的**一个完整回合**。

在 `superstep` 里没有“边”的概念，只有 **Channel（状态通道）** 和 **Node（计算节点）**。每个超步都严格按三个阶段推进：

```text
               ┌──────────────── 超步 Superstep t ────────────────┐
               │                                                  │
   Channel ───▶│ 1. Plan    找出本拍被触发的节点                   │
   (版本 v)     │    (订阅的通道版本更新，或上一拍发出的动态 Send)  │
               │                    │                             │
               │                    ▼                             │
               │ 2. Execute 并发运行这些节点（读同一份旧状态快照） │
               │    Node A ──┐  Node B ──┐  Node C ──┐            │
               │             ▼           ▼           ▼            │
               │          [writes]    [writes]    [writes]        │
               │                    │                             │
               │ ───────── 同步屏障 Barrier (全部完成) ─────────  │
               │                    │                             │
               │ 3. Update  按确定顺序把 writes 归并进通道         │
               │    (推进通道版本 v → v+1，持久化 Checkpoint)      │
               └────────────────────┼─────────────────────────────┘
                                    ▼
                           进入 Superstep t+1
                       （直到没有节点被触发，停机）
```

> **串行图如何运行？**
> 串行只是并发的特例：如果第 `t` 拍只有 1 个节点被触发，引擎就会直接在当前 goroutine 上运行它（零并发调度开销），表现为严格的串行；当同一拍同时触发多个节点（或通过 `Send` 扇出多个任务）时，它们就会自动并发执行，并在屏障处按确定顺序合并结果。

---

## 核心能力一览

### 1. 五种内置泛型状态通道（`channel/`）
- **`LastValue[T]`**：保留最新值（覆盖写）。同一超步收到多个写入会报 `ErrInvalidUpdate`，防止并发写冲突。
- **`BinaryOp[T]`（`NewReducer` / `NewReducerWithInit`）**：通用归约通道，支持同超步多节点并发写入并按确定顺序折叠（如切片追加、数值累加）。
- **`EphemeralValue[T]`**：阅后即焚通道，值只存活一个超步，下一拍无新写入自动清空（编译“有向边”的核心原语）。
- **`Topic[T]`**：消息列表通道，支持“每拍重置”和“跨超步累加”两种模式。
- **`Barrier[T]`**：汇聚屏障通道，等待所有预设上游 key 全部到达后才触发下游节点，触发后自动重置（扇入 Join 的核心原语）。

### 2. 动态扇出（`Send`）与唯一流式入口（`Engine.Stream` / `iter.Seq2`）
- 节点可以在 `Result.Sends` 中向任意节点动态派发任意数量的任务，在下一超步并发执行（Map-Reduce / 并发 Tool Call 的底层基础）。
- **单一执行原语 `Engine.Stream`**：不保留冗余的同步 `Run` 入口，全部执行与断点恢复统一走 Go 原生迭代器 `iter.Seq2[Event, error]`——`for ev, err := range eng.Stream(...)`，天然支持实时观测与随时 `break` 零泄漏退出。

### 3. Checkpoint、容错重试与时间旅行（`checkpoint/`）
- 提供标准 `checkpoint.Saver` 接口与两个开箱即用的内置实现：
  - **`MemorySaver`**：内存并发安全实现，适合单测与本地开发；
  - **`FileSaver`**：基于标准库 `encoding/gob` 的本地文件持久化实现（原子重命名防写坏），进程重启后可直接恢复现场。
- **同超步容错（PendingWrites）**：同一超步里如果节点 A 成功、节点 B 失败，重试时引擎会自动复用 A 已缓存的产出，只重跑 B。
- **状态检视与时间旅行**：提供 `GetState`、`GetStateHistory`、`UpdateState` 与 `WithCheckpointID`，可随时查看历史任意一步状态、修改通道值并分叉重跑。

### 4. 人机协同中断与恢复（Interrupt / Resume）
- **静态断点**：`WithInterruptBefore("node")` / `WithInterruptAfter("node")`（支持 `"*"` 通配）。
- **动态中断**：在节点函数内部任意位置调用 `superstep.Interrupt(ctx, payload)` 暂停执行，拿到人工反馈后通过 `WithResume(value)` 恢复；支持同一节点内顺序多次 `Interrupt()`。

### 5. 生产级节点治理（`policy.go`）
- **指数退避重试（`RetryPolicy`）**：支持节点级 `Node.Retry` 与全局 `WithDefaultRetry`，支持 `RetryOn` 错误过滤；自动跳过 `Interrupt()` 和 `context` 取消信号。
- **节点级超时（`Node.Timeout`）**：为单个节点的每次执行独立设置超时上限。
- **洋葱模型中间件（`WithMiddleware`）**：无侵入织入日志、耗时统计、Tracing、Panic 捕获等横切逻辑。

---

## 目录结构与代码导读（适合按顺序阅读学习）

```text
superstep/
├── channel/                # 第一站：理解状态如何存储与合并
│   ├── channel.go          # Channel 核心接口定义
│   ├── last_value.go       # 单写覆盖通道
│   ├── reducer.go          # 多写归约通道（BinaryOp）
│   ├── ephemeral.go        # 阅后即焚通道（“边”的本质）
│   ├── topic.go            # 列表发布/订阅通道
│   └── barrier.go          # 多分支汇聚屏障通道
├── checkpoint/             # 第二站：理解快照如何保存与恢复
│   ├── checkpoint.go       # Checkpoint / PendingWrite / Saver 接口
│   ├── memory.go           # 内存版 Saver
│   └── file.go             # 本地文件持久化 Saver（gob + 原子替换）
├── write.go                # Write / Send / Result 原语
├── node.go                 # Node / Input / Get[T] / NodeFunc
├── policy.go               # RetryPolicy（指数退避）与 Middleware（中间件）
├── config.go               # RunConfig 与全部 With* 函数式选项
├── event.go                # Stream 生命周期事件模型
├── interrupt.go            # 动态 Interrupt(ctx, payload) 与 InterruptError
├── engine.go               # Engine 拓扑校验与不可变编译
├── loop.go                 # 第三站（核心）：Plan -> Execute -> Update 超步主循环
├── state.go                # GetState / GetStateHistory / UpdateState（时间旅行）
├── id.go                   # 时间有序 CheckpointID 生成器
├── *_test.go               # 覆盖全部场景的单元测试与基准测试
└── examples/approval/      # 完整端到端示例（并行检查 + Barrier + 中间件 + 人工审批恢复）
```

---

## 快速体验

```bash
# 运行全部单元测试并开启 Go 竞态检测器（-race）
go test -v -race ./...

# 运行基准性能测试
go test -bench=. -benchmem ./...

# 运行端到端发布审批流水线示例
go run ./examples/approval
```
