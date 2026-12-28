package checkpoint

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

func init() {
	// 预先注册常见空结构体等基础类型，确保使用 Ephemeral[struct{}] / Barrier 信号时
	// 直接开箱即可通过 gob 落盘与反序列化，无需用户手动注册。
	gob.Register(struct{}{})
}

// RegisterType 注册自定义业务类型以便 FileSaver（gob 编解码）能正确序列化/反序列化 any 字段。
// 如果你的通道里存放了自定义 struct、切片或 map（非基础内置类型），请在程序启动时调用一次：
//
//	checkpoint.RegisterType(MyState{})
func RegisterType(v any) {
	gob.Register(v)
}

// FileSaver 是基于本地文件（纯 Go 标准库 encoding/gob）实现的持久化 Saver。
// 进程重启后，依然可以按 ThreadID / CheckpointID 恢复历史状态、继续执行或进行时间旅行。
//
// 写入采用“先写临时文件再原子重命名（os.Rename）”策略，避免写入中途崩溃把文件写坏。
// 适合单机部署、CLI 工具、本地演示，同时也作为编写 Redis/PostgreSQL/SQLite Saver 的参考模板。
type FileSaver struct {
	mu      sync.RWMutex
	path    string
	threads map[string]*fileThreadStore
}

// fileThreadStore 是导出字段版的线程存储结构，供 gob 编码落盘使用。
type fileThreadStore struct {
	Order       []string
	Checkpoints map[string]Checkpoint
	Writes      map[string][]PendingWrite
}

type fileSnapshot struct {
	Threads map[string]*fileThreadStore
}

// NewFileSaver 打开或创建一个指向 path 的本地持久化 Saver。
// 若文件已存在，会自动加载其中的全部历史快照；若文件不存在，则会在首次 Put 时创建。
func NewFileSaver(path string) (*FileSaver, error) {
	if path == "" {
		return nil, errors.New("checkpoint: file path must not be empty")
	}
	fs := &FileSaver{
		path:    path,
		threads: make(map[string]*fileThreadStore),
	}
	if err := fs.load(); err != nil {
		return nil, err
	}
	return fs, nil
}

func (f *FileSaver) Get(_ context.Context, threadID, checkpointID string) (*Tuple, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ts, ok := f.threads[threadID]
	if !ok || len(ts.Order) == 0 {
		return nil, ErrNotFound
	}

	targetID := checkpointID
	if targetID == "" {
		targetID = ts.Order[len(ts.Order)-1]
	}

	cp, ok := ts.Checkpoints[targetID]
	if !ok {
		return nil, fmt.Errorf("%w: thread=%q checkpoint=%q", ErrNotFound, threadID, targetID)
	}

	return &Tuple{
		Checkpoint:    cloneCheckpoint(cp),
		PendingWrites: clonePendingWrites(ts.Writes[targetID]),
	}, nil
}

func (f *FileSaver) Put(_ context.Context, cp Checkpoint) error {
	if cp.ThreadID == "" {
		return errors.New("checkpoint: ThreadID must not be empty")
	}
	if cp.ID == "" {
		return errors.New("checkpoint: ID must not be empty")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	ts, ok := f.threads[cp.ThreadID]
	if !ok {
		ts = &fileThreadStore{
			Checkpoints: make(map[string]Checkpoint),
			Writes:      make(map[string][]PendingWrite),
		}
		f.threads[cp.ThreadID] = ts
	}

	prev, hadPrev := ts.Checkpoints[cp.ID]
	if !hadPrev {
		ts.Order = append(ts.Order, cp.ID)
	}
	ts.Checkpoints[cp.ID] = cloneCheckpoint(cp)

	if err := f.flushLocked(); err != nil {
		// 落盘失败时回滚内存修改，保持内存与磁盘一致。
		if hadPrev {
			ts.Checkpoints[cp.ID] = prev
		} else {
			delete(ts.Checkpoints, cp.ID)
			ts.Order = ts.Order[:len(ts.Order)-1]
		}
		return err
	}
	return nil
}

func (f *FileSaver) PutWrites(_ context.Context, threadID, checkpointID string, writes []PendingWrite) error {
	if len(writes) == 0 {
		return nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	ts, ok := f.threads[threadID]
	if !ok {
		return fmt.Errorf("%w: thread=%q", ErrNotFound, threadID)
	}
	if _, exists := ts.Checkpoints[checkpointID]; !exists {
		return fmt.Errorf("%w: thread=%q checkpoint=%q", ErrNotFound, threadID, checkpointID)
	}

	prevLen := len(ts.Writes[checkpointID])
	ts.Writes[checkpointID] = append(ts.Writes[checkpointID], clonePendingWrites(writes)...)

	if err := f.flushLocked(); err != nil {
		ts.Writes[checkpointID] = ts.Writes[checkpointID][:prevLen]
		return err
	}
	return nil
}

func (f *FileSaver) List(_ context.Context, threadID string, limit int) ([]Tuple, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ts, ok := f.threads[threadID]
	if !ok || len(ts.Order) == 0 {
		return nil, nil
	}

	n := len(ts.Order)
	count := n
	if limit > 0 && limit < count {
		count = limit
	}

	out := make([]Tuple, 0, count)
	for i := n - 1; i >= n-count; i-- {
		id := ts.Order[i]
		out = append(out, Tuple{
			Checkpoint:    cloneCheckpoint(ts.Checkpoints[id]),
			PendingWrites: clonePendingWrites(ts.Writes[id]),
		})
	}
	return out, nil
}

func (f *FileSaver) load() error {
	data, err := os.ReadFile(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("checkpoint: read file %q: %w", f.path, err)
	}
	if len(data) == 0 {
		return nil
	}

	var snap fileSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snap); err != nil {
		return fmt.Errorf("checkpoint: decode file %q: %w", f.path, err)
	}
	if snap.Threads != nil {
		f.threads = snap.Threads
	}
	return nil
}

func (f *FileSaver) flushLocked() error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(fileSnapshot{Threads: f.threads}); err != nil {
		return fmt.Errorf("checkpoint: encode snapshot: %w", err)
	}

	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("checkpoint: create directory %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".superstep-cp-*.tmp")
	if err != nil {
		return fmt.Errorf("checkpoint: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("checkpoint: write temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("checkpoint: close temp file: %w", err)
	}

	if err := os.Rename(tmpPath, f.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("checkpoint: replace checkpoint file: %w", err)
	}
	return nil
}
