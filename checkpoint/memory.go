package checkpoint

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
)

// MemorySaver 是基于内存、并发安全的 Saver 实现，适合单元测试、本地开发和无持久化需求的场景。
// 内部在 Put/Get 时都会对 map 和 slice 做防御性克隆，避免调用方后续修改污染已存储快照。
type MemorySaver struct {
	mu      sync.RWMutex
	threads map[string]*threadStore
}

type threadStore struct {
	order       []string // 按插入时间从旧到新排列的 Checkpoint ID 列表
	checkpoints map[string]Checkpoint
	writes      map[string][]PendingWrite
}

// NewMemorySaver 创建一个空的内存 Checkpoint 存储器。
func NewMemorySaver() *MemorySaver {
	return &MemorySaver{
		threads: make(map[string]*threadStore),
	}
}

func (m *MemorySaver) Get(_ context.Context, threadID, checkpointID string) (*Tuple, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ts, ok := m.threads[threadID]
	if !ok || len(ts.order) == 0 {
		return nil, ErrNotFound
	}

	targetID := checkpointID
	if targetID == "" {
		targetID = ts.order[len(ts.order)-1]
	}

	cp, ok := ts.checkpoints[targetID]
	if !ok {
		return nil, fmt.Errorf("%w: thread=%q checkpoint=%q", ErrNotFound, threadID, targetID)
	}

	return &Tuple{
		Checkpoint:    cloneCheckpoint(cp),
		PendingWrites: clonePendingWrites(ts.writes[targetID]),
	}, nil
}

func (m *MemorySaver) Put(_ context.Context, cp Checkpoint) error {
	if cp.ThreadID == "" {
		return fmt.Errorf("checkpoint: ThreadID must not be empty")
	}
	if cp.ID == "" {
		return fmt.Errorf("checkpoint: ID must not be empty")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	ts, ok := m.threads[cp.ThreadID]
	if !ok {
		ts = &threadStore{
			checkpoints: make(map[string]Checkpoint),
			writes:      make(map[string][]PendingWrite),
		}
		m.threads[cp.ThreadID] = ts
	}

	if _, exists := ts.checkpoints[cp.ID]; !exists {
		ts.order = append(ts.order, cp.ID)
	}
	ts.checkpoints[cp.ID] = cloneCheckpoint(cp)
	return nil
}

func (m *MemorySaver) PutWrites(_ context.Context, threadID, checkpointID string, writes []PendingWrite) error {
	if len(writes) == 0 {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	ts, ok := m.threads[threadID]
	if !ok {
		return fmt.Errorf("%w: thread=%q", ErrNotFound, threadID)
	}
	if _, exists := ts.checkpoints[checkpointID]; !exists {
		return fmt.Errorf("%w: thread=%q checkpoint=%q", ErrNotFound, threadID, checkpointID)
	}

	ts.writes[checkpointID] = append(ts.writes[checkpointID], clonePendingWrites(writes)...)
	return nil
}

func (m *MemorySaver) List(_ context.Context, threadID string, limit int) ([]Tuple, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ts, ok := m.threads[threadID]
	if !ok || len(ts.order) == 0 {
		return nil, nil
	}

	n := len(ts.order)
	count := n
	if limit > 0 && limit < count {
		count = limit
	}

	out := make([]Tuple, 0, count)
	for i := n - 1; i >= n-count; i-- {
		id := ts.order[i]
		out = append(out, Tuple{
			Checkpoint:    cloneCheckpoint(ts.checkpoints[id]),
			PendingWrites: clonePendingWrites(ts.writes[id]),
		})
	}
	return out, nil
}

func cloneCheckpoint(cp Checkpoint) Checkpoint {
	out := cp
	if cp.ChannelValues != nil {
		out.ChannelValues = maps.Clone(cp.ChannelValues)
	}
	if cp.ChannelVersions != nil {
		out.ChannelVersions = maps.Clone(cp.ChannelVersions)
	}
	if cp.VersionsSeen != nil {
		out.VersionsSeen = make(map[string]map[string]uint64, len(cp.VersionsSeen))
		for k, v := range cp.VersionsSeen {
			out.VersionsSeen[k] = maps.Clone(v)
		}
	}
	if cp.PendingSends != nil {
		out.PendingSends = slices.Clone(cp.PendingSends)
	}
	if cp.Metadata != nil {
		out.Metadata = maps.Clone(cp.Metadata)
	}
	return out
}

func clonePendingWrites(writes []PendingWrite) []PendingWrite {
	if len(writes) == 0 {
		return nil
	}
	out := make([]PendingWrite, len(writes))
	for i, w := range writes {
		out[i] = w
		if w.Send != nil {
			cp := *w.Send
			out[i].Send = &cp
		}
	}
	return out
}
