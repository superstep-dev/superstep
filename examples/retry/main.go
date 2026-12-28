package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// 本案例演示 superstep 的两层容错机制：
//
//  1. 节点内自动重试（RetryPolicy）：call_api 遇到前 2 次瞬时网络抖动，第 3 次通过指数退避自动恢复；
//  2. 超步级容错续跑（Checkpointer + PendingWrites）：
//     同一超步内有两个并发节点：
//     - expensive_job（昂贵计算，首次就成功，产出被记入 PendingWrites）；
//     - external_write（外部写入，首次彻底失败导致本次 Run 报错退出）；
//     当外层稍后用同一个 ThreadID 重试 Run 时，引擎会跳过 expensive_job（绝不重复扣费/重复计算），
//     只重跑失败的 external_write，随后进入汇总节点完成整条流水线！
func main() {
	var apiAttempts atomic.Int32
	var expensiveRuns atomic.Int32
	var writeAttempts atomic.Int32

	errTransient := errors.New("503 service temporarily unavailable")
	errDownstream := errors.New("downstream database locked")
	expensiveDone := make(chan struct{})

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"start":       channel.NewEphemeral[struct{}](),
			"api_ready":   channel.NewEphemeral[struct{}](),
			"api_data":    channel.NewLastValue[string](),
			"step2_items": channel.NewTopic[string](true),
			"join":        channel.NewBarrier("expensive_job", "external_write"),
			"final":       channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "call_api",
				Triggers: []string{"start"},
				// 节点级自动重试策略：最多尝试 3 次，指数退避。
				Retry: &superstep.RetryPolicy{
					MaxAttempts:     3,
					InitialInterval: 20 * time.Millisecond,
					BackoffFactor:   2.0,
					RetryOn:         func(err error) bool { return errors.Is(err, errTransient) },
				},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					n := apiAttempts.Add(1)
					if n < 3 {
						fmt.Printf("  [call_api] 第 %d 次尝试失败 (%v)，等待退避重试...\n", n, errTransient)
						return superstep.Result{}, errTransient
					}
					fmt.Printf("  [call_api] 第 %d 次尝试成功！\n", n)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "api_data", Value: "token-xyz"},
							{Channel: "api_ready", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "expensive_job",
				Triggers: []string{"api_ready"},
				Reads:    []string{"api_data"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					cnt := expensiveRuns.Add(1)
					if cnt == 1 {
						defer close(expensiveDone)
					}
					fmt.Printf("  [expensive_job] 执行昂贵任务（累计第 %d 次执行）\n", cnt)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "step2_items", Value: "expensive-result"},
							{Channel: "join", Value: "expensive_job"},
						},
					}, nil
				},
			},
			{
				Name:     "external_write",
				Triggers: []string{"api_ready"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					cnt := writeAttempts.Add(1)
					if cnt == 1 {
						<-expensiveDone // 确保兄弟节点已先跑完并写入 PendingWrites
						fmt.Printf("  [external_write] 第 1 次执行失败: %v\n", errDownstream)
						return superstep.Result{}, errDownstream
					}
					fmt.Printf("  [external_write] 第 %d 次执行成功！\n", cnt)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "step2_items", Value: "write-ok"},
							{Channel: "join", Value: "external_write"},
						},
					}, nil
				},
			},
			{
				Name:     "finish",
				Triggers: []string{"join"},
				Reads:    []string{"step2_items"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					items, _ := superstep.Get[[]string](in, "step2_items")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "final", Value: fmt.Sprintf("汇总完成: %v", items)},
						},
					}, nil
				},
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	saver := checkpoint.NewMemorySaver()
	const threadID = "job-retry-1"

	fmt.Println("=== 第 1 次运行（call_api 自动重试成功；Superstep 2 中 external_write 失败） ===")
	var firstErr error
	for _, err := range eng.Stream(ctx,
		[]superstep.Write{{Channel: "start", Value: struct{}{}}},
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID(threadID),
	) {
		if err != nil {
			firstErr = err
			break
		}
	}
	fmt.Printf("第 1 次运行返回错误: %v\n", firstErr)

	fmt.Println("\n=== 第 2 次从断点续跑（跳过已成功的 call_api 和 expensive_job，仅重跑 external_write） ===")
	var out map[string]any
	for ev, err := range eng.Stream(ctx,
		nil,
		superstep.WithCheckpointer(saver),
		superstep.WithThreadID(threadID),
	) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			out = ev.Values
		}
	}
	fmt.Printf("最终结果: %v\n", out["final"])
	fmt.Printf("验证执行次数 -> call_api=%d, expensive_job=%d (未重复执行!), external_write=%d\n",
		apiAttempts.Load(), expensiveRuns.Load(), writeAttempts.Load())
}
