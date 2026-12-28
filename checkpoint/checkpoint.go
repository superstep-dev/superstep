// Package checkpoint 定义了超步运行时的状态快照（Checkpoint）模型与持久化存储接口。
//
// 在 Pregel 模型里，所有状态只在超步边界（Barrier）集中更新，因此每个超步结束时的
// 通道值 + 通道版本号 + 节点已读版本号 + 待执行 Send 就构成了一份完整、可随时恢复的快照。
// 借助 Checkpoint，引擎天然支持：
//   - 多轮会话记忆（同一 ThreadID 续跑）；
//   - 崩溃容错重试（借助 PendingWrites，同超步已跑完的兄弟节点不会重复执行）；
//   - 人工审批暂停/恢复（Interrupt / Resume）；
//   - 时间旅行（指定历史 CheckpointID 回放或修改状态分叉重跑）。
package checkpoint

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound 表示在 Saver 中未找到匹配的 ThreadID 或 CheckpointID。
var ErrNotFound = errors.New("checkpoint: not found")

// PendingSend 记录某一步产出的、等待在下一超步执行的动态 Send 任务。
type PendingSend struct {
	Node  string
	Input any
}

// PendingWrite 记录一个“尚未走到超步屏障”但已经成功跑完的单个节点的产出。
// 如果同一超步内有 A、B 两个并发节点，A 成功了而 B 报错或触发人工中断，
// A 的产出会被记入 PendingWrite；下次重试/恢复时，引擎会直接复用 A 的缓存产出，只重跑 B。
type PendingWrite struct {
	TaskID  string
	Channel string
	Value   any
	Send    *PendingSend
	// Noop 为 true 表示该任务成功执行完毕，但没有产出任何 Write 或 Send（依然要标记已完成，防止重复跑）。
	Noop bool
	// Resume 为 true 表示该记录保存的是某个多段中断节点之前已经消费过的 Resume 值。
	Resume bool
}

// Checkpoint 表示某一个超步边界上的不可变运行时快照。
type Checkpoint struct {
	// ID 是本次快照的全局唯一标识（按时间有序）。
	ID string
	// ParentID 指向上一个快照的 ID，串联起整条执行历史链（甚至树状分叉历史）。
	ParentID string
	// ThreadID 标识一次逻辑会话或工作流实例。
	ThreadID string
	// Step 记录该快照对应的超步编号（0 表示初始输入阶段，1, 2, ... 表示各超步结束）。
	Step int
	// Timestamp 记录快照创建时间（UTC）。
	Timestamp time.Time
	// ChannelValues 保存各非空通道通过 Channel.Checkpoint() 导出的值。
	ChannelValues map[string]any
	// ChannelVersions 保存各通道当前的单调递增版本号。
	ChannelVersions map[string]uint64
	// VersionsSeen 记录每个节点上次运行时见过的各触发通道版本号（Plan 阶段判断是否再次触发的依据）。
	VersionsSeen map[string]map[string]uint64
	// PendingSends 保存本超步产出、留待下一超步执行的动态 Send 列表。
	PendingSends []PendingSend
	// Metadata 存放调用方自定义元信息与来源标记（如 source=input/loop/update）。
	Metadata map[string]any
}

// Tuple 将某个 Checkpoint 与挂载在其上的 PendingWrites 打包返回。
type Tuple struct {
	Checkpoint    Checkpoint
	PendingWrites []PendingWrite
}

// Saver 定义了 Checkpoint 的持久化接口。
// 所有实现都必须是并发安全的（同一 Engine 可能同时服务成百上千个 ThreadID）。
type Saver interface {
	// Get 按 threadID 读取快照。
	// 若 checkpointID 为空字符串，返回该线程最新的一条快照；否则精确读取指定快照。
	// 未找到时必须返回 ErrNotFound（或包裹 ErrNotFound 的错误）。
	Get(ctx context.Context, threadID, checkpointID string) (*Tuple, error)

	// Put 保存一条新的 Checkpoint 快照。
	Put(ctx context.Context, cp Checkpoint) error

	// PutWrites 将某超步内已完成任务的中间产出挂载到父 Checkpoint 上，用于容错与中断恢复。
	PutWrites(ctx context.Context, threadID, checkpointID string, writes []PendingWrite) error

	// List 按“从新到旧”的顺序返回指定线程的历史快照列表。
	// 若 limit > 0，则最多返回 limit 条。
	List(ctx context.Context, threadID string, limit int) ([]Tuple, error)
}
