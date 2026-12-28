package superstep_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// BenchmarkSerialChain 衡量 3 节点串行链（无持久化）的纯引擎调度开销。
func BenchmarkSerialChain(b *testing.B) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start": channel.NewEphemeral[int](),
			"s1":    channel.NewEphemeral[struct{}](),
			"s2":    channel.NewEphemeral[struct{}](),
			"val":   channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "n1",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[int](in, "start")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "val", Value: v + 1},
							{Channel: "s1", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "n2",
				Triggers: []string{"s1"},
				Reads:    []string{"val"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[int](in, "val")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "val", Value: v * 2},
							{Channel: "s2", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "n3",
				Triggers: []string{"s2"},
				Reads:    []string{"val"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[int](in, "val")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "val", Value: v - 1}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	initial := []superstep.Write{{Channel: "start", Value: 10}}

	b.ResetTimer()
	for range b.N {
		if _, err := drainStream(ctx, eng, initial); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkParallelFanOut8 衡量单超步 8 路动态 Send 并发扇出 + Reducer 归并的调度开销。
func BenchmarkParallelFanOut8(b *testing.B) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start": channel.NewEphemeral[int](),
			"sum":   channel.NewReducer(func(cur, upd int) int { return cur + upd }),
		},
		Nodes: []superstep.Node{
			{
				Name:     "scatter",
				Triggers: []string{"start"},
				Reads:    []string{"start"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					n, _ := superstep.Get[int](in, "start")
					sends := make([]superstep.Send, n)
					for i := range n {
						sends[i] = superstep.Send{Node: "worker", Input: i + 1}
					}
					return superstep.Result{Sends: sends}, nil
				},
			},
			{
				Name: "worker",
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v := in.SendPayload.(int)
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "sum", Value: v * v}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	initial := []superstep.Write{{Channel: "start", Value: 8}}

	b.ResetTimer()
	for range b.N {
		if _, err := drainStream(ctx, eng, initial); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWithMemoryCheckpointer 衡量开启 MemorySaver 持久化快照后的运行开销。
func BenchmarkWithMemoryCheckpointer(b *testing.B) {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"go":  channel.NewEphemeral[int](),
			"out": channel.NewLastValue[int](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "step",
				Triggers: []string{"go"},
				Reads:    []string{"go"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					v, _ := superstep.Get[int](in, "go")
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "out", Value: v + 1}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	saver := checkpoint.NewMemorySaver()
	initial := []superstep.Write{{Channel: "go", Value: 1}}

	b.ResetTimer()
	for i := range b.N {
		if _, err := drainStream(ctx, eng, initial,
			superstep.WithCheckpointer(saver),
			superstep.WithThreadID(fmt.Sprintf("t-%d", i)),
		); err != nil {
			b.Fatal(err)
		}
	}
}
