package superstep_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// TestCheckpointMultiTurnResume verifies that running multiple turns against the same
// ThreadID persists and accumulates state across invocations (like a multi-turn conversation).
func TestCheckpointMultiTurnResume(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"inbox": channel.NewEphemeral[string](),
			"log": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
		},
		Nodes: []superstep.Node{
			{
				Name:     "append",
				Triggers: []string{"inbox"},
				Reads:    []string{"inbox"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					msg, _ := superstep.Get[string](in, "inbox")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "log", Value: []string{msg}}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	saver := checkpoint.NewMemorySaver()
	ctx := context.Background()

	// Turn 1
	out1, err := drainStream(ctx, eng,
		[]superstep.Write{{Channel: "inbox", Value: "hello"}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("thread-1"),
	)
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	if !slices.Equal(out1["log"].([]string), []string{"hello"}) {
		t.Fatalf("turn 1 log = %v", out1["log"])
	}

	// Turn 2 on the same ThreadID should continue from Turn 1's state.
	out2, err := drainStream(ctx, eng,
		[]superstep.Write{{Channel: "inbox", Value: "world"}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("thread-1"),
	)
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if !slices.Equal(out2["log"].([]string), []string{"hello", "world"}) {
		t.Fatalf("turn 2 log = %v", out2["log"])
	}

	// Inspect state and history.
	snap, err := eng.GetState(ctx, saver, "thread-1", "")
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	if snap.Step != 2 || len(snap.Next) != 0 {
		t.Fatalf("unexpected latest snapshot: step=%d next=%v", snap.Step, snap.Next)
	}

	history, err := eng.GetStateHistory(ctx, saver, "thread-1", 0)
	if err != nil {
		t.Fatalf("GetStateHistory failed: %v", err)
	}
	// Expect 4 checkpoints: input(0), loop(1), input(1), loop(2).
	if len(history) != 4 {
		t.Fatalf("expected 4 history checkpoints, got %d", len(history))
	}
}

// TestCheckpointFaultTolerantRetry verifies that when one of two concurrent nodes in a
// superstep fails, the already-succeeded sibling's writes are saved as PendingWrites
// so retrying the run does NOT re-execute the succeeded node.
func TestCheckpointFaultTolerantRetry(t *testing.T) {
	var stableCalls atomic.Int32
	var flakyCalls atomic.Int32
	errBoom := errors.New("transient failure")
	stableRan := make(chan struct{})

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start": channel.NewEphemeral[struct{}](),
			"results": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
			"join":  channel.NewBarrier("stable", "flaky"),
			"final": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "stable",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					if stableCalls.Add(1) == 1 {
						defer close(stableRan)
					}
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "results", Value: []string{"stable-ok"}},
							{Channel: "join", Value: "stable"},
						},
					}, nil
				},
			},
			{
				Name:     "flaky",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					if flakyCalls.Add(1) == 1 {
						// Ensure "stable" runs concurrently and completes before "flaky" fails.
						<-stableRan
						return superstep.Result{}, errBoom
					}
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "results", Value: []string{"flaky-ok"}},
							{Channel: "join", Value: "flaky"},
						},
					}, nil
				},
			},
			{
				Name:     "merge",
				Triggers: []string{"join"},
				Reads:    []string{"results"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					r, _ := superstep.Get[[]string](in, "results")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "final", Value: r[0] + "+" + r[1]}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	saver := checkpoint.NewMemorySaver()
	ctx := context.Background()

	_, err = drainStream(ctx, eng,
		[]superstep.Write{{Channel: "start", Value: struct{}{}}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("retry-thread"),
	)
	if !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom on first attempt, got %v", err)
	}
	if stableCalls.Load() != 1 || flakyCalls.Load() != 1 {
		t.Fatalf("after attempt 1: stable=%d flaky=%d", stableCalls.Load(), flakyCalls.Load())
	}

	// Retry with nil initial writes: resumes from last checkpoint, skips "stable" via PendingWrites,
	// re-runs only "flaky", then proceeds to "merge".
	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("retry-thread"),
	)
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if stableCalls.Load() != 1 {
		t.Fatalf("expected stable node to run only once across retry, ran %d times", stableCalls.Load())
	}
	if flakyCalls.Load() != 2 {
		t.Fatalf("expected flaky node to run twice, ran %d times", flakyCalls.Load())
	}
	if out["final"] != "stable-ok+flaky-ok" {
		t.Fatalf("final = %v, want stable-ok+flaky-ok", out["final"])
	}
}

// TestTimeTravelAndUpdateState verifies replaying from a historical checkpoint and
// branching state via UpdateState.
func TestTimeTravelAndUpdateState(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":  channel.NewEphemeral[int](),
			"step1":  channel.NewEphemeral[struct{}](),
			"val":    channel.NewLastValue[int](),
			"result": channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "add_ten",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					x, _ := superstep.Get[int](in, "start")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "val", Value: x + 10},
							{Channel: "step1", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "double",
				Triggers: []string{"step1"},
				Reads:    []string{"val"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[int](in, "val")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "result", Value: v * 2}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	saver := checkpoint.NewMemorySaver()
	ctx := context.Background()

	// Original run: 5 -> +10 = 15 -> *2 = 30.
	var step1CheckpointID string
	for ev, err := range eng.Stream(ctx,
		[]superstep.Write{{Channel: "start", Value: 5}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("tt-1"),
	) {
		if err != nil {
			t.Fatalf("Stream failed: %v", err)
		}
		if ev.Kind == superstep.EventStepEnd && ev.Step == 1 {
			step1CheckpointID = ev.CheckpointID
		}
	}
	if step1CheckpointID == "" {
		t.Fatal("missing step 1 checkpoint ID")
	}

	// Verify step 1 snapshot shows val=15 and Next=["double"].
	snap1, err := eng.GetState(ctx, saver, "tt-1", step1CheckpointID)
	if err != nil {
		t.Fatalf("GetState(step1) failed: %v", err)
	}
	if snap1.Values["val"] != 15 || !slices.Equal(snap1.Next, []string{"double"}) {
		t.Fatalf("unexpected step1 snapshot: val=%v next=%v", snap1.Values["val"], snap1.Next)
	}

	// Time-travel: branch off step 1, override val=100, and resume from that forked checkpoint!
	forkedCP, err := eng.UpdateState(ctx, saver, "tt-1", step1CheckpointID, []superstep.Write{
		{Channel: "val", Value: 100},
	})
	if err != nil {
		t.Fatalf("UpdateState failed: %v", err)
	}

	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("tt-1"),
		superstep.WithCheckpointID(forkedCP),
	)
	if err != nil {
		t.Fatalf("time-travel Run failed: %v", err)
	}
	if out["result"] != 200 {
		t.Fatalf("time-travel result = %v, want 200", out["result"])
	}
}
