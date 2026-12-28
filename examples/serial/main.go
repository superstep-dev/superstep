package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
)

// 本案例是学习 superstep 的第一站：最简单的串行流水线。
//
// 拓扑结构（3 个节点依次串行执行）：
//
//	load（加载文本） ──▶ clean（清洗空格/转大写） ──▶ format（加前缀输出）
//
// 核心知识点：
//  1. superstep 底层没有“边（Edge）”的概念，节点间的顺序靠 EphemeralValue（阅后即焚通道）驱动；
//  2. Superstep 1 只触发 load，Superstep 2 只触发 clean，Superstep 3 只触发 format；
//  3. 每拍只有 1 个节点就绪，引擎直接走快速路径同步运行，表现出来就是严格的串行。
func main() {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			// 3 个“阅后即焚”控制通道：等价于 START -> load -> clean -> format 的有向边。
			"in":         channel.NewEphemeral[string](),
			"load_done":  channel.NewEphemeral[struct{}](),
			"clean_done": channel.NewEphemeral[struct{}](),

			// 2 个业务状态通道：跨超步持久保存数据。
			"text":   channel.NewLastValue[string](),
			"output": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "load",
				Triggers: []string{"in"}, // 订阅 "in"，有写入时唤醒
				Reads:    []string{"in"}, // 只读 "in" 通道
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					raw, _ := superstep.Get[string](in, "in")
					fmt.Printf("[Superstep %d] load 节点读取原始输入: %q\n", in.Step, raw)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "text", Value: raw},
							{Channel: "load_done", Value: struct{}{}}, // 发信号唤醒下一个节点 clean
						},
					}, nil
				},
			},
			{
				Name:     "clean",
				Triggers: []string{"load_done"},
				Reads:    []string{"text"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					text, _ := superstep.Get[string](in, "text")
					cleaned := strings.ToUpper(strings.TrimSpace(text))
					fmt.Printf("[Superstep %d] clean 节点清洗结果: %q\n", in.Step, cleaned)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "text", Value: cleaned},
							{Channel: "clean_done", Value: struct{}{}}, // 发信号唤醒 format
						},
					}, nil
				},
			},
			{
				Name:     "format",
				Triggers: []string{"clean_done"},
				Reads:    []string{"text"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					text, _ := superstep.Get[string](in, "text")
					final := "RESULT => " + text
					fmt.Printf("[Superstep %d] format 节点输出: %q\n", in.Step, final)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "output", Value: final},
							// 不再写任何触发通道 => 下一拍 Plan 结果为空 => 自动停机
						},
					}, nil
				},
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// 使用 Stream 观察每一个超步结束后的通道状态快照。
	for ev, err := range eng.Stream(context.Background(), []superstep.Write{
		{Channel: "in", Value: "   hello superstep   "},
	}) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			fmt.Printf("  --> 超步 %d 屏障完成，当前非空通道: %v\n", ev.Step, ev.Values)
		}
	}
}
