package superstep_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// TestRetryPolicyAndTimeout 验证节点级指数退避重试、错误过滤（RetryOn）以及单次超时控制。
func TestRetryPolicyAndTimeout(t *testing.T) {
	errTemp := errors.New("temporary network glitch")
	errFatal := errors.New("bad request")

	t.Run("transient error succeeds on retry", func(t *testing.T) {
		var attempts atomic.Int32
		eng, err := superstep.New(superstep.Spec{
			Channels: map[string]channel.Channel{
				"go":  channel.NewEphemeral[struct{}](),
				"out": channel.NewLastValue[string](),
			},
			Nodes: []superstep.Node{
				{
					Name:     "fetch",
					Triggers: []string{"go"},
					Retry: &superstep.RetryPolicy{
						MaxAttempts:     3,
						InitialInterval: 5 * time.Millisecond,
						BackoffFactor:   2,
						RetryOn:         func(err error) bool { return errors.Is(err, errTemp) },
					},
					Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
						if attempts.Add(1) < 3 {
							return superstep.Result{}, errTemp
						}
						return superstep.Result{
							Writes: []superstep.Write{{Channel: "out", Value: "recovered"}},
						}, nil
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		res, err := drainStream(context.Background(), eng, []superstep.Write{{Channel: "go", Value: struct{}{}}})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if attempts.Load() != 3 || res["out"] != "recovered" {
			t.Fatalf("attempts=%d out=%v", attempts.Load(), res["out"])
		}
	})

	t.Run("non-retryable error fails immediately", func(t *testing.T) {
		var attempts atomic.Int32
		eng, err := superstep.New(superstep.Spec{
			Channels: map[string]channel.Channel{"go": channel.NewEphemeral[struct{}]()},
			Nodes: []superstep.Node{
				{
					Name:     "strict",
					Triggers: []string{"go"},
					Retry: &superstep.RetryPolicy{
						MaxAttempts:     5,
						InitialInterval: time.Millisecond,
						RetryOn:         func(err error) bool { return errors.Is(err, errTemp) },
					},
					Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
						attempts.Add(1)
						return superstep.Result{}, errFatal
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = drainStream(context.Background(), eng, []superstep.Write{{Channel: "go", Value: struct{}{}}})
		if !errors.Is(err, errFatal) {
			t.Fatalf("expected errFatal, got %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt without retry, got %d", attempts.Load())
		}
	})

	t.Run("node timeout triggers DeadlineExceeded", func(t *testing.T) {
		eng, err := superstep.New(superstep.Spec{
			Channels: map[string]channel.Channel{"go": channel.NewEphemeral[struct{}]()},
			Nodes: []superstep.Node{
				{
					Name:     "slow",
					Triggers: []string{"go"},
					Timeout:  20 * time.Millisecond,
					Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
						<-ctx.Done()
						return superstep.Result{}, ctx.Err()
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = drainStream(context.Background(), eng, []superstep.Write{{Channel: "go", Value: struct{}{}}})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	})

	t.Run("interrupt is never retried", func(t *testing.T) {
		var attempts atomic.Int32
		eng, err := superstep.New(superstep.Spec{
			Channels: map[string]channel.Channel{"go": channel.NewEphemeral[struct{}]()},
			Nodes: []superstep.Node{
				{
					Name:     "gate",
					Triggers: []string{"go"},
					Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
						attempts.Add(1)
						_, err := superstep.Interrupt(ctx, "wait")
						return superstep.Result{}, err
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = drainStream(context.Background(), eng,
			[]superstep.Write{{Channel: "go", Value: struct{}{}}},
			superstep.WithDefaultRetry(superstep.RetryPolicy{MaxAttempts: 5, InitialInterval: time.Millisecond}),
		)
		if _, ok := superstep.IsInterrupt(err); !ok {
			t.Fatalf("expected InterruptError, got %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("Interrupt must not trigger retries, ran %d times", attempts.Load())
		}
	})
}

// TestMiddlewareOnionOrder 验证多个中间件按洋葱模型从外到内依次包裹节点执行。
func TestMiddlewareOnionOrder(t *testing.T) {
	var trace []string

	mw1 := func(node string, next superstep.NodeFunc) superstep.NodeFunc {
		return func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
			trace = append(trace, "mw1:before:"+node)
			res, err := next(ctx, in)
			trace = append(trace, "mw1:after:"+node)
			return res, err
		}
	}
	mw2 := func(node string, next superstep.NodeFunc) superstep.NodeFunc {
		return func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
			trace = append(trace, "mw2:before:"+node)
			res, err := next(ctx, in)
			trace = append(trace, "mw2:after:"+node)
			return res, err
		}
	}

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"go":  channel.NewEphemeral[struct{}](),
			"out": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "work",
				Triggers: []string{"go"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					trace = append(trace, "run:work")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "out", Value: "ok"}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = drainStream(context.Background(), eng,
		[]superstep.Write{{Channel: "go", Value: struct{}{}}},
		superstep.WithMiddleware(mw1, mw2),
	)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	want := []string{
		"mw1:before:work",
		"mw2:before:work",
		"run:work",
		"mw2:after:work",
		"mw1:after:work",
	}
	if !slices.Equal(trace, want) {
		t.Fatalf("trace = %v, want %v", trace, want)
	}
}

// TestFileSaverEndToEndInterruptResume 验证使用 FileSaver 落盘后，
// 即使重新构造 FileSaver（模拟进程重启），依然能从中断处无缝恢复运行。
func TestFileSaverEndToEndInterruptResume(t *testing.T) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":  channel.NewEphemeral[string](),
			"s1":     channel.NewEphemeral[struct{}](),
			"result": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "step1",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[string](in, "start")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "result", Value: v},
							{Channel: "s1", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "step2",
				Triggers: []string{"s1"},
				Reads:    []string{"result"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					ans, err := superstep.Interrupt(ctx, "confirm?")
					if err != nil {
						return superstep.Result{}, err
					}
					prev, _ := superstep.Get[string](in, "result")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "result", Value: prev + ":" + ans.(string)}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx := context.Background()
	cpPath := filepath.Join(t.TempDir(), "workflow.gob")

	// 进程 1：跑至 Interrupt 暂停并落盘。
	saver1, err := checkpoint.NewFileSaver(cpPath)
	if err != nil {
		t.Fatalf("NewFileSaver 1 failed: %v", err)
	}
	_, err = drainStream(ctx, eng,
		[]superstep.Write{{Channel: "start", Value: "order-99"}},
		superstep.WithCheckpointer(saver1),
		superstep.WithThreadID("t-file"),
	)
	if _, ok := superstep.IsInterrupt(err); !ok {
		t.Fatalf("expected InterruptError, got %v", err)
	}

	// 进程 2：重新打开文件恢复并完成剩余超步。
	saver2, err := checkpoint.NewFileSaver(cpPath)
	if err != nil {
		t.Fatalf("NewFileSaver 2 failed: %v", err)
	}
	out, err := drainStream(ctx, eng,
		nil,
		superstep.WithCheckpointer(saver2),
		superstep.WithThreadID("t-file"),
		superstep.WithResume("approved"),
	)
	if err != nil {
		t.Fatalf("resume after restart failed: %v", err)
	}
	if out["result"] != "order-99:approved" {
		t.Fatalf("result = %v, want order-99:approved", out["result"])
	}
}
