package superstep

// EventKind 标识 Engine.Stream 产出的生命周期事件类型。
type EventKind string

const (
	// EventStepStart 表示一个新的超步即将开始执行。
	EventStepStart EventKind = "step_start"
	// EventNodeStart 表示某个节点任务即将开始执行。
	EventNodeStart EventKind = "node_start"
	// EventNodeEnd 表示某个节点任务执行完成，并携带它产出的 Writes 与 Sends。
	EventNodeEnd EventKind = "node_end"
	// EventChannelUpdate 表示超步屏障已将本轮 Writes 归并进对应通道。
	EventChannelUpdate EventKind = "channel_update"
	// EventStepEnd 表示整个超步结束，Values 为本步完成后的最新通道快照，CheckpointID 为已保存的快照 ID。
	EventStepEnd EventKind = "step_end"
	// EventInterrupt 表示执行命中静态断点或动态 Interrupt() 而暂停。
	EventInterrupt EventKind = "interrupt"
)

// Event 描述 Engine.Stream 在超步推进过程中向外推送的一条可观测事件。
type Event struct {
	Kind   EventKind
	Step   int
	Node   string
	Writes []Write
	Sends  []Send
	// Values 仅在 EventStepEnd 中填充，表示当前所有非空通道的最新快照。
	Values map[string]any
	// CheckpointID 在启用了 Checkpointer 时，记录当前步结束或中断所对应的 Checkpoint ID。
	CheckpointID string
	// Interrupts 仅在 EventInterrupt 中填充，记录触发暂停的节点与上下文负载。
	Interrupts []InterruptInfo
}
