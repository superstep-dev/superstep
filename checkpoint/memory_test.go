package checkpoint

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemorySaverCRUDAndOrdering(t *testing.T) {
	ctx := context.Background()
	s := NewMemorySaver()

	if _, err := s.Get(ctx, "t1", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	cp1 := Checkpoint{
		ID:              "cp-1",
		ThreadID:        "t1",
		Step:            0,
		Timestamp:       time.Now().UTC(),
		ChannelValues:   map[string]any{"x": 1},
		ChannelVersions: map[string]uint64{"x": 1},
	}
	if err := s.Put(ctx, cp1); err != nil {
		t.Fatalf("Put cp1 failed: %v", err)
	}

	// Mutating caller's map after Put must not corrupt stored checkpoint.
	cp1.ChannelValues["x"] = 999

	got, err := s.Get(ctx, "t1", "")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Checkpoint.ID != "cp-1" || got.Checkpoint.ChannelValues["x"] != 1 {
		t.Fatalf("unexpected checkpoint: %+v", got.Checkpoint)
	}

	if err := s.PutWrites(ctx, "t1", "cp-1", []PendingWrite{
		{TaskID: "step:1:node:a", Channel: "y", Value: "ok"},
	}); err != nil {
		t.Fatalf("PutWrites failed: %v", err)
	}

	cp2 := Checkpoint{
		ID:        "cp-2",
		ParentID:  "cp-1",
		ThreadID:  "t1",
		Step:      1,
		Timestamp: time.Now().UTC(),
	}
	if err := s.Put(ctx, cp2); err != nil {
		t.Fatalf("Put cp2 failed: %v", err)
	}

	// Latest checkpoint should be cp-2.
	latest, err := s.Get(ctx, "t1", "")
	if err != nil || latest.Checkpoint.ID != "cp-2" {
		t.Fatalf("expected cp-2, got %+v (%v)", latest, err)
	}

	// Explicit lookup of cp-1 should include its PendingWrites.
	older, err := s.Get(ctx, "t1", "cp-1")
	if err != nil || len(older.PendingWrites) != 1 || older.PendingWrites[0].Value != "ok" {
		t.Fatalf("expected pending write on cp-1, got %+v (%v)", older, err)
	}

	// List returns newest-first and honors limit.
	all, err := s.List(ctx, "t1", 0)
	if err != nil || len(all) != 2 || all[0].Checkpoint.ID != "cp-2" || all[1].Checkpoint.ID != "cp-1" {
		t.Fatalf("unexpected List(0): %+v (%v)", all, err)
	}
	limited, err := s.List(ctx, "t1", 1)
	if err != nil || len(limited) != 1 || limited[0].Checkpoint.ID != "cp-2" {
		t.Fatalf("unexpected List(1): %+v (%v)", limited, err)
	}
}
