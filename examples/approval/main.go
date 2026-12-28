package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

func main() {
	// 演示一个完整的发布审批流水线，覆盖 superstep 的核心特性：
	//
	//   prepare（准备）
	//      │
	//      ├──▶ scan_security（安全扫描，并发）──┐
	//      └──▶ run_tests（运行单测，并发）     ├──▶ [Barrier 汇聚] ──▶ deploy（人工审批暂停）──▶ notify（通知）
	//
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"release":  channel.NewEphemeral[string](),
			"prepared": channel.NewEphemeral[struct{}](),
			"checks": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
			"checks_done": channel.NewBarrier("scan_security", "run_tests"),
			"deployed":    channel.NewEphemeral[struct{}](),
			"summary":     channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "prepare",
				Triggers: []string{"release"},
				Reads:    []string{"release"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					rel, _ := superstep.Get[string](in, "release")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "summary", Value: "release=" + rel},
							{Channel: "prepared", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "scan_security",
				Triggers: []string{"prepared"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "checks", Value: []string{"security:pass"}},
							{Channel: "checks_done", Value: "scan_security"},
						},
					}, nil
				},
			},
			{
				Name:     "run_tests",
				Triggers: []string{"prepared"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "checks", Value: []string{"tests:pass"}},
							{Channel: "checks_done", Value: "run_tests"},
						},
					}, nil
				},
			},
			{
				Name:     "deploy",
				Triggers: []string{"checks_done"},
				Reads:    []string{"summary", "checks"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					checks, _ := superstep.Get[[]string](in, "checks")
					// 节点内主动触发动态中断，等待人工审批意见。
					decision, err := superstep.Interrupt(ctx, fmt.Sprintf("检查项 %v 全部通过，是否批准发布？", checks))
					if err != nil {
						return superstep.Result{}, err
					}
					summary, _ := superstep.Get[string](in, "summary")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "summary", Value: fmt.Sprintf("%s checks=%v decision=%v", summary, checks, decision)},
							{Channel: "deployed", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "notify",
				Triggers: []string{"deployed"},
				Reads:    []string{"summary"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					summary, _ := superstep.Get[string](in, "summary")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "summary", Value: summary + " [已发送上线通知]"},
						},
					}, nil
				},
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// 演示中间件：记录每个节点的执行耗时。
	timingMiddleware := func(node string, next superstep.NodeFunc) superstep.NodeFunc {
		return func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
			start := time.Now()
			res, err := next(ctx, in)
			fmt.Printf("  [middleware] step=%d node=%-14s cost=%v err=%v\n", in.Step, node, time.Since(start), err)
			return res, err
		}
	}

	ctx := context.Background()
	saver := checkpoint.NewMemorySaver()
	threadID := "deploy-2026-12"

	fmt.Println("=== 阶段 1：自动执行直到人工审批中断 ===")
	for ev, err := range eng.Stream(ctx,
		[]superstep.Write{{Channel: "release", Value: "v1.0.0"}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID(threadID),
		superstep.WithMiddleware(timingMiddleware),
	) {
		if ie, ok := superstep.IsInterrupt(err); ok {
			fmt.Printf("[已暂停] step=%d 提示=%v checkpoint=%s\n", ie.Step, ie.Interrupts[0].Value, ie.CheckpointID)
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			fmt.Printf("超步 %d 完成 -> values=%v\n", ev.Step, ev.Values)
		}
	}

	fmt.Println("\n=== 阶段 2：收到人工批准，从断点恢复继续执行 ===")
	var final map[string]any
	for ev, err := range eng.Stream(ctx,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID(threadID),
		superstep.WithResume("APPROVED"),
		superstep.WithMiddleware(timingMiddleware),
	) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			final = ev.Values
		}
	}
	fmt.Printf("最终状态: %v\n", final["summary"])
}
