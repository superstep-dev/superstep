package superstep_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// TestStaticInterruptBeforeAndAfter verifies pausing before/after specific nodes
// and resuming cleanly from the saved checkpoint.
func TestStaticInterruptBeforeAndAfter(t *testing.T) {
	var ran []string
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":  channel.NewEphemeral[string](),
			"s1":     channel.NewEphemeral[struct{}](),
			"s2":     channel.NewEphemeral[struct{}](),
			"status": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "draft",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					ran = append(ran, "draft")
					topic, _ := superstep.Get[string](in, "start")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "status", Value: "draft:" + topic},
							{Channel: "s1", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "publish",
				Triggers: []string{"s1"},
				Reads:    []string{"status"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					ran = append(ran, "publish")
					st, _ := superstep.Get[string](in, "status")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "status", Value: st + "->published"},
							{Channel: "s2", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "notify",
				Triggers: []string{"s2"},
				Reads:    []string{"status"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					ran = append(ran, "notify")
					st, _ := superstep.Get[string](in, "status")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "status", Value: st + "->notified"}},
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

	// Run with InterruptBefore("publish") and InterruptAfter("publish").
	_, err = drainStream(ctx, eng,
		[]superstep.Write{{Channel: "start", Value: "release-v1"}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("pub-1"),
		superstep.WithInterruptBefore("publish"),
		superstep.WithInterruptAfter("publish"),
	)
	ie, ok := superstep.IsInterrupt(err)
	if !ok {
		t.Fatalf("expected InterruptError before publish, got %v", err)
	}
	if len(ie.Interrupts) != 1 || ie.Interrupts[0].Node != "publish" || ie.Interrupts[0].When != "before" {
		t.Fatalf("unexpected interrupt info: %+v", ie.Interrupts)
	}

	// Resume: executes "publish", then hits InterruptAfter("publish").
	_, err = drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("pub-1"),
		superstep.WithInterruptBefore("publish"),
		superstep.WithInterruptAfter("publish"),
	)
	ie, ok = superstep.IsInterrupt(err)
	if !ok {
		t.Fatalf("expected InterruptError after publish, got %v", err)
	}
	if len(ie.Interrupts) != 1 || ie.Interrupts[0].Node != "publish" || ie.Interrupts[0].When != "after" {
		t.Fatalf("unexpected interrupt info: %+v", ie.Interrupts)
	}

	// Resume again: executes "notify" and finishes.
	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("pub-1"),
		superstep.WithInterruptBefore("publish"),
		superstep.WithInterruptAfter("publish"),
	)
	if err != nil {
		t.Fatalf("final resume failed: %v", err)
	}
	if out["status"] != "draft:release-v1->published->notified" {
		t.Fatalf("status = %v", out["status"])
	}
	if len(ran) != 3 || ran[0] != "draft" || ran[1] != "publish" || ran[2] != "notify" {
		t.Fatalf("unexpected execution order: %v", ran)
	}
}

// TestDynamicInterruptAndMultiResume verifies LangGraph-style dynamic Interrupt(ctx, payload)
// including multiple sequential Interrupt() calls inside a single node.
func TestDynamicInterruptAndMultiResume(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":  channel.NewEphemeral[string](),
			"result": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "approval_flow",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					action, _ := superstep.Get[string](in, "start")

					// First human-in-the-loop prompt.
					approved, err := superstep.Interrupt(ctx, "approve "+action+"?")
					if err != nil {
						return superstep.Result{}, err
					}
					if approved != true {
						return superstep.Result{
							Writes: []superstep.Write{{Channel: "result", Value: "rejected"}},
						}, nil
					}

					// Second human-in-the-loop prompt inside the same node.
					comment, err := superstep.Interrupt(ctx, "add approval comment:")
					if err != nil {
						return superstep.Result{}, err
					}

					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "result", Value: fmt.Sprintf("approved:%s:%v", action, comment)},
						},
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

	// Attempt 1: hits first Interrupt.
	_, err = drainStream(ctx, eng,
		[]superstep.Write{{Channel: "start", Value: "deploy-prod"}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("hitl-1"),
	)
	ie, ok := superstep.IsInterrupt(err)
	if !ok || len(ie.Interrupts) != 1 || ie.Interrupts[0].Value != "approve deploy-prod?" {
		t.Fatalf("expected first interrupt, got err=%v", err)
	}

	// Resume 1 with true: passes first Interrupt, hits second Interrupt.
	_, err = drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("hitl-1"),
		superstep.WithResume(true),
	)
	ie, ok = superstep.IsInterrupt(err)
	if !ok || len(ie.Interrupts) != 1 || ie.Interrupts[0].Value != "add approval comment:" {
		t.Fatalf("expected second interrupt, got err=%v", err)
	}

	// Resume 2 with comment: completes node!
	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("hitl-1"),
		superstep.WithResume("LGTM"),
	)
	if err != nil {
		t.Fatalf("final resume failed: %v", err)
	}
	if out["result"] != "approved:deploy-prod:LGTM" {
		t.Fatalf("result = %v", out["result"])
	}
}

// TestDynamicInterruptSiblingNotReexecuted verifies that if node A finishes and sibling
// node B interrupts in the same superstep, resuming re-runs ONLY node B.
func TestDynamicInterruptSiblingNotReexecuted(t *testing.T) {
	var siblingCalls atomic.Int32

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start": channel.NewEphemeral[struct{}](),
			"items": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
		},
		Nodes: []superstep.Node{
			{
				Name:     "fast_sibling",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					siblingCalls.Add(1)
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "items", Value: []string{"sibling"}}},
					}, nil
				},
			},
			{
				Name:     "human_gate",
				Triggers: []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					ans, err := superstep.Interrupt(ctx, "confirm?")
					if err != nil {
						return superstep.Result{}, err
					}
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "items", Value: []string{fmt.Sprint(ans)}}},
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
		superstep.WithThreadID("sib-1"),
	)
	if _, ok := superstep.IsInterrupt(err); !ok {
		t.Fatalf("expected interrupt, got %v", err)
	}
	if siblingCalls.Load() != 1 {
		t.Fatalf("expected sibling to run once before pause, ran %d", siblingCalls.Load())
	}

	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID("sib-1"),
		superstep.WithResume("confirmed"),
	)
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if siblingCalls.Load() != 1 {
		t.Fatalf("sibling should NOT re-execute on resume, ran %d times", siblingCalls.Load())
	}
	items := out["items"].([]string)
	if len(items) != 2 || items[0] != "sibling" || items[1] != "confirmed" {
		t.Fatalf("items = %v, want [sibling confirmed]", items)
	}
}
