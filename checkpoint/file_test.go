package checkpoint

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestFileSaverPersistAndReload(t *testing.T) {
	type customPayload struct {
		Tag   string
		Score int
	}
	RegisterType(customPayload{})

	ctx := context.Background()
	filePath := filepath.Join(t.TempDir(), "state.gob")

	// 第一次打开：写入快照与 PendingWrites，模拟进程退出前落盘。
	s1, err := NewFileSaver(filePath)
	if err != nil {
		t.Fatalf("NewFileSaver failed: %v", err)
	}

	cp1 := Checkpoint{
		ID:              "cp-1",
		ThreadID:        "order-42",
		Step:            1,
		Timestamp:       time.Now().UTC(),
		ChannelValues:   map[string]any{"payload": customPayload{Tag: "vip", Score: 99}, "sig": struct{}{}},
		ChannelVersions: map[string]uint64{"payload": 1, "sig": 1},
		VersionsSeen:    map[string]map[string]uint64{"worker": {"sig": 1}},
		PendingSends:    []PendingSend{{Node: "notify", Input: "sms"}},
		Metadata:        map[string]any{"source": "loop"},
	}
	if err := s1.Put(ctx, cp1); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if err := s1.PutWrites(ctx, "order-42", "cp-1", []PendingWrite{
		{TaskID: "step:2:node:audit", Channel: "logs", Value: []string{"done"}},
	}); err != nil {
		t.Fatalf("PutWrites failed: %v", err)
	}

	// 第二次打开同一个文件：模拟进程重启后重新加载。
	s2, err := NewFileSaver(filePath)
	if err != nil {
		t.Fatalf("reload NewFileSaver failed: %v", err)
	}

	got, err := s2.Get(ctx, "order-42", "")
	if err != nil {
		t.Fatalf("Get after reload failed: %v", err)
	}
	if got.Checkpoint.ID != "cp-1" || got.Checkpoint.Step != 1 {
		t.Fatalf("unexpected checkpoint: %+v", got.Checkpoint)
	}
	if got.Checkpoint.ChannelValues["payload"] != (customPayload{Tag: "vip", Score: 99}) {
		t.Fatalf("unexpected payload: %#v", got.Checkpoint.ChannelValues["payload"])
	}
	if len(got.Checkpoint.PendingSends) != 1 || got.Checkpoint.PendingSends[0].Node != "notify" {
		t.Fatalf("unexpected pending sends: %+v", got.Checkpoint.PendingSends)
	}
	if len(got.PendingWrites) != 1 || !slices.Equal(got.PendingWrites[0].Value.([]string), []string{"done"}) {
		t.Fatalf("unexpected pending writes: %+v", got.PendingWrites)
	}
}
