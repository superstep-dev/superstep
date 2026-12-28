package superstep

import (
	"context"
	"fmt"
	"time"

	"github.com/superstep-dev/superstep/checkpoint"
)

// StateSnapshot 是某个线程在指定 Checkpoint 时刻的可检视状态快照。
type StateSnapshot struct {
	// Values 是该快照时刻所有非空通道的值。
	Values map[string]any
	// Next 是如果从该快照继续执行，下一个超步计划触发的节点名称列表（空切片表示已停机）。
	Next []string
	// Step 是产生该快照的超步编号。
	Step         int
	ThreadID     string
	CheckpointID string
	ParentID     string
	Timestamp    time.Time
	Metadata     map[string]any
}

// GetState 读取指定线程的最新快照（当 checkpointID 为空）或某条历史快照，
// 并推算出下一步即将执行的节点列表 Next。
func (e *Engine) GetState(
	ctx context.Context,
	saver checkpoint.Saver,
	threadID, checkpointID string,
) (*StateSnapshot, error) {
	if saver == nil {
		return nil, fmt.Errorf("%w: Checkpointer must not be nil", ErrInvalidConfig)
	}
	if threadID == "" {
		return nil, fmt.Errorf("%w: ThreadID must not be empty", ErrInvalidConfig)
	}

	tuple, err := saver.Get(ctx, threadID, checkpointID)
	if err != nil {
		return nil, err
	}

	return e.snapshotFromCheckpoint(tuple.Checkpoint)
}

// GetStateHistory 按从新到旧的顺序返回指定线程的历史状态快照列表。
// 当 limit > 0 时，最多返回 limit 条记录。
func (e *Engine) GetStateHistory(
	ctx context.Context,
	saver checkpoint.Saver,
	threadID string,
	limit int,
) ([]StateSnapshot, error) {
	if saver == nil {
		return nil, fmt.Errorf("%w: Checkpointer must not be nil", ErrInvalidConfig)
	}
	if threadID == "" {
		return nil, fmt.Errorf("%w: ThreadID must not be empty", ErrInvalidConfig)
	}

	tuples, err := saver.List(ctx, threadID, limit)
	if err != nil {
		return nil, err
	}

	out := make([]StateSnapshot, 0, len(tuples))
	for _, t := range tuples {
		snap, err := e.snapshotFromCheckpoint(t.Checkpoint)
		if err != nil {
			return nil, err
		}
		out = append(out, *snap)
	}
	return out, nil
}

// UpdateState 在已有快照（或最新快照，当 checkpointID 为空）之上应用一组外部写入，
// 并生成一条新的子 Checkpoint 保存到 saver，返回新快照的 CheckpointID。
//
// 典型用途：
//   - 时间旅行（Time-Travel）：回到历史第 N 步，修改某个通道值生成分叉快照，再用 WithCheckpointID 重跑；
//   - 人工干预：在 InterruptBefore 暂停时由人工修正状态，再继续恢复执行。
func (e *Engine) UpdateState(
	ctx context.Context,
	saver checkpoint.Saver,
	threadID, checkpointID string,
	writes []Write,
) (string, error) {
	if saver == nil {
		return "", fmt.Errorf("%w: Checkpointer must not be nil", ErrInvalidConfig)
	}
	if threadID == "" {
		return "", fmt.Errorf("%w: ThreadID must not be empty", ErrInvalidConfig)
	}

	tuple, err := saver.Get(ctx, threadID, checkpointID)
	if err != nil {
		return "", err
	}

	state := e.newRunState()
	if err := state.restore(tuple.Checkpoint); err != nil {
		return "", fmt.Errorf("restore checkpoint %q: %w", tuple.Checkpoint.ID, err)
	}
	if err := state.applyWrites(writes); err != nil {
		return "", err
	}

	cp := state.buildCheckpoint(
		threadID,
		tuple.Checkpoint.ID,
		tuple.Checkpoint.Step,
		fromPendingSends(tuple.Checkpoint.PendingSends),
		map[string]any{"source": "update"},
	)
	if err := saver.Put(ctx, cp); err != nil {
		return "", fmt.Errorf("save updated checkpoint: %w", err)
	}
	return cp.ID, nil
}

func (e *Engine) snapshotFromCheckpoint(cp checkpoint.Checkpoint) (*StateSnapshot, error) {
	state := e.newRunState()
	if err := state.restore(cp); err != nil {
		return nil, fmt.Errorf("restore checkpoint %q: %w", cp.ID, err)
	}
	tasks, err := e.plan(state, cp.Step+1, fromPendingSends(cp.PendingSends))
	if err != nil {
		return nil, err
	}
	next := make([]string, len(tasks))
	for i, t := range tasks {
		next[i] = t.node.Name
	}
	return &StateSnapshot{
		Values:       state.snapshotAll(),
		Next:         next,
		Step:         cp.Step,
		ThreadID:     cp.ThreadID,
		CheckpointID: cp.ID,
		ParentID:     cp.ParentID,
		Timestamp:    cp.Timestamp,
		Metadata:     cp.Metadata,
	}, nil
}
