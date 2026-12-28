package superstep_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
)

// TestSerialChain demonstrates how a classic linear graph (load -> process -> finalize)
// runs one node per superstep using ephemeral trigger channels.
func TestSerialChain(t *testing.T) {
	var order []string

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":        channel.NewEphemeral[string](),
			"load_done":    channel.NewEphemeral[struct{}](),
			"process_done": channel.NewEphemeral[struct{}](),
			"data":         channel.NewLastValue[string](),
			"result":       channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "load",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					order = append(order, fmt.Sprintf("load@step%d", in.Step))
					src, _ := superstep.Get[string](in, "start")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "data", Value: "loaded:" + src},
							{Channel: "load_done", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "process",
				Triggers: []string{"load_done"},
				Reads:    []string{"data"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					order = append(order, fmt.Sprintf("process@step%d", in.Step))
					data, _ := superstep.Get[string](in, "data")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "data", Value: data + "|processed"},
							{Channel: "process_done", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "finalize",
				Triggers: []string{"process_done"},
				Reads:    []string{"data"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					order = append(order, fmt.Sprintf("finalize@step%d", in.Step))
					data, _ := superstep.Get[string](in, "data")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "result", Value: data + "|final"},
						},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	out, err := drainStream(context.Background(), eng, []superstep.Write{
		{Channel: "start", Value: "file.txt"},
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	wantOrder := []string{"load@step1", "process@step2", "finalize@step3"}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("order = %v, want %v", order, wantOrder)
	}
	if out["result"] != "loaded:file.txt|processed|final" {
		t.Fatalf("result = %v", out["result"])
	}
	// Ephemeral channels must have been cleared by the end of the run.
	if _, exists := out["start"]; exists {
		t.Fatalf("expected ephemeral channel 'start' to be cleared")
	}
}

// TestFanOutFanInWithBarrier verifies parallel execution in a single superstep
// with deterministic reducer merging and a Barrier channel synchronizing fan-in.
func TestFanOutFanInWithBarrier(t *testing.T) {
	var inFlight atomic.Int32
	var maxConcurrent atomic.Int32

	recordConcurrency := func() func() {
		cur := inFlight.Add(1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		return func() { inFlight.Add(-1) }
	}

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start": channel.NewEphemeral[struct{}](),
			"branch_out": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
			"join":  channel.NewBarrier("branch_a", "branch_b"),
			"final": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "branch_a",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					done := recordConcurrency()
					defer done()
					// Sleep longer than branch_b to prove deterministic write ordering despite finish time.
					time.Sleep(30 * time.Millisecond)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "branch_out", Value: []string{"A"}},
							{Channel: "join", Value: "branch_a"},
						},
					}, nil
				},
			},
			{
				Name:     "branch_b",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					done := recordConcurrency()
					defer done()
					time.Sleep(5 * time.Millisecond)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "branch_out", Value: []string{"B"}},
							{Channel: "join", Value: "branch_b"},
						},
					}, nil
				},
			},
			{
				Name:     "merge",
				Triggers: []string{"join"},
				Reads:    []string{"branch_out"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					items, _ := superstep.Get[[]string](in, "branch_out")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "final", Value: fmt.Sprintf("merged:%v@step%d", items, in.Step)},
						},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	out, err := drainStream(context.Background(), eng, []superstep.Write{
		{Channel: "start", Value: struct{}{}},
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if maxConcurrent.Load() < 2 {
		t.Fatalf("expected branch_a and branch_b to run concurrently, maxConcurrent=%d", maxConcurrent.Load())
	}
	// branch_a is registered before branch_b, so even though branch_b finishes first,
	// writes MUST be applied in deterministic order ["A", "B"].
	if out["final"] != "merged:[A B]@step2" {
		t.Fatalf("final = %v, want merged:[A B]@step2", out["final"])
	}
}

// TestCycleAndMaxSteps verifies cyclic graphs (the core pattern for Agent loops)
// as well as ErrMaxStepsExceeded protection against infinite loops.
func TestCycleAndMaxSteps(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"count": channel.NewLastValue[int](),
			"done":  channel.NewLastValue[bool](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "increment",
				Triggers: []string{"count"},
				Reads:    []string{"count"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					n, _ := superstep.Get[int](in, "count")
					if n >= 5 {
						return superstep.Result{
							Writes: []superstep.Write{{Channel: "done", Value: true}},
						}, nil
					}
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "count", Value: n + 1}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// Normal termination: 0 -> 1 -> 2 -> 3 -> 4 -> 5 -> done (6 supersteps).
	out, err := drainStream(context.Background(), eng, []superstep.Write{
		{Channel: "count", Value: 0},
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if out["count"] != 5 || out["done"] != true {
		t.Fatalf("unexpected output: %v", out)
	}

	// Hitting MaxSteps stops the cycle cleanly with ErrMaxStepsExceeded.
	_, err = drainStream(context.Background(), eng, []superstep.Write{
		{Channel: "count", Value: 0},
	}, superstep.WithMaxSteps(3))
	if !errors.Is(err, superstep.ErrMaxStepsExceeded) {
		t.Fatalf("expected ErrMaxStepsExceeded, got %v", err)
	}
}

// TestDynamicSendMapReduce verifies dynamic fan-out using Send (e.g., parallel tool calls or map-reduce).
func TestDynamicSendMapReduce(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"inputs": channel.NewEphemeral[[]int](),
			"squares": channel.NewReducer(func(cur, upd []int) []int {
				return append(append([]int(nil), cur...), upd...)
			}),
			"sum": channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "scatter",
				Triggers: []string{"inputs"},
				Reads:    []string{"inputs"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					nums, _ := superstep.Get[[]int](in, "inputs")
					sends := make([]superstep.Send, len(nums))
					for i, n := range nums {
						sends[i] = superstep.Send{Node: "square", Input: n}
					}
					return superstep.Result{Sends: sends}, nil
				},
			},
			{
				// Trigger-less worker node: only runs when dynamically dispatched via Send.
				Name: "square",
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					if !in.IsSend {
						return superstep.Result{}, errors.New("expected Send invocation")
					}
					n := in.SendPayload.(int)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "squares", Value: []int{n * n}},
						},
					}, nil
				},
			},
			{
				Name:     "reduce",
				Triggers: []string{"squares"},
				Reads:    []string{"squares"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					sq, _ := superstep.Get[[]int](in, "squares")
					total := 0
					for _, v := range sq {
						total += v
					}
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "sum", Value: total}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	out, err := drainStream(context.Background(), eng, []superstep.Write{
		{Channel: "inputs", Value: []int{2, 3, 4}},
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !slices.Equal(out["squares"].([]int), []int{4, 9, 16}) {
		t.Fatalf("squares = %v, want [4 9 16]", out["squares"])
	}
	if out["sum"] != 29 {
		t.Fatalf("sum = %v, want 29", out["sum"])
	}
}

// TestStreamEarlyBreak verifies iter.Seq2 streaming and clean cancellation when caller breaks early.
func TestStreamEarlyBreak(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"n": channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "inc",
				Triggers: []string{"n"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					n, _ := superstep.Get[int](in, "n")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "n", Value: n + 1}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	var lastStep int
	for ev, err := range eng.Stream(context.Background(), []superstep.Write{{Channel: "n", Value: 0}}) {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ev.Kind == superstep.EventStepEnd {
			lastStep = ev.Step
			if ev.Step == 2 {
				break
			}
		}
	}
	if lastStep != 2 {
		t.Fatalf("expected to stop at step 2, got %d", lastStep)
	}
}

// TestConcurrentRunsOnSameEngine ensures Engine is immutable and safe for concurrent runs.
func TestConcurrentRunsOnSameEngine(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"x":   channel.NewEphemeral[int](),
			"out": channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "double",
				Triggers: []string{"x"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					x, _ := superstep.Get[int](in, "x")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "out", Value: x * 2}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	const workers = 16
	errCh := make(chan error, workers)
	for i := range workers {
		go func(n int) {
			res, err := drainStream(context.Background(), eng, []superstep.Write{{Channel: "x", Value: n}})
			if err != nil {
				errCh <- err
				return
			}
			if res["out"] != n*2 {
				errCh <- fmt.Errorf("input %d: got %v, want %d", n, res["out"], n*2)
				return
			}
			errCh <- nil
		}(i)
	}
	for range workers {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
}
