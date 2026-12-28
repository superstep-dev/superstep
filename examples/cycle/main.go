package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
)

// 本案例演示“带环状态图（Cycle）”与条件路由——这也是 LangGraph / Agent 循环（思考 -> 执行 -> 观察 -> 再思考）的底层本质。
//
// 拓扑结构：
//
//	             ┌──────────────（未达成目标，继续循环）──────────────┐
//	             ▼                                                   │
//	[goal] ──▶ planner（决策） ──（需要行动）──▶ executor（执行工具） ──┘
//	             │
//	             └──（目标达成）──▶ finish（总结输出，停机）
//
// 核心知识点：
//  1. Pregel 不限制图必须是 DAG，只要通道版本不断更新，节点就会自然循环；
//  2. “条件边”的本质：在节点内部用普通的 if/else 决定往哪一条控制通道写信号；
//  3. WithMaxSteps 相当于 LangGraph 的 recursion_limit，防止环路失控死循环。
func main() {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			// 业务状态：当前进度与历史日志。
			"target":   channel.NewLastValue[int](),
			"progress": channel.NewLastValue[int](),
			"trace": channel.NewReducer(func(cur, upd []string) []string {
				return append(append([]string(nil), cur...), upd...)
			}),
			"answer": channel.NewLastValue[string](),

			// 控制流通道（阅后即焚）：用于表示条件分支走向。
			"to_planner":  channel.NewEphemeral[struct{}](),
			"to_executor": channel.NewEphemeral[int](), // 携带本次计划推进的步长
			"to_finish":   channel.NewEphemeral[struct{}](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "planner",
				Triggers: []string{"to_planner"},
				Reads:    []string{"target", "progress"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					target, _ := superstep.Get[int](in, "target")
					progress, _ := superstep.Get[int](in, "progress")

					// 条件判断：达成目标走 finish，否则继续派发给 executor。
					if progress >= target {
						fmt.Printf("[Step %d] planner: 进度 %d/%d 已达标，路由到 finish\n", in.Step, progress, target)
						return superstep.Result{
							Writes: []superstep.Write{
								{Channel: "trace", Value: []string{"planner->finish"}},
								{Channel: "to_finish", Value: struct{}{}},
							},
						}, nil
					}

					delta := 30
					fmt.Printf("[Step %d] planner: 进度 %d/%d 未达标，决定执行 +%d\n", in.Step, progress, target, delta)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "trace", Value: []string{fmt.Sprintf("planner->exec(+%d)", delta)}},
							{Channel: "to_executor", Value: delta},
						},
					}, nil
				},
			},
			{
				Name:     "executor",
				Triggers: []string{"to_executor"},
				Reads:    []string{"progress", "to_executor"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					progress, _ := superstep.Get[int](in, "progress")
					delta, _ := superstep.Get[int](in, "to_executor")
					next := progress + delta
					fmt.Printf("[Step %d] executor: 执行完成，进度 %d -> %d，回到 planner\n", in.Step, progress, next)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "progress", Value: next},
							{Channel: "trace", Value: []string{fmt.Sprintf("exec(%d)", next)}},
							{Channel: "to_planner", Value: struct{}{}}, // 回到 planner，形成环！
						},
					}, nil
				},
			},
			{
				Name:     "finish",
				Triggers: []string{"to_finish"},
				Reads:    []string{"progress", "trace"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					progress, _ := superstep.Get[int](in, "progress")
					trace, _ := superstep.Get[[]string](in, "trace")
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "answer", Value: fmt.Sprintf("完成！最终进度=%d，轨迹=%v", progress, trace)},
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

	fmt.Println("=== 场景 1：正常收敛（目标 80，每次 +30，循环 3 轮后达标） ===")
	var out map[string]any
	for ev, err := range eng.Stream(ctx, []superstep.Write{
		{Channel: "target", Value: 80},
		{Channel: "progress", Value: 0},
		{Channel: "to_planner", Value: struct{}{}},
	}) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			out = ev.Values
		}
	}
	fmt.Println("输出:", out["answer"])

	fmt.Println("\n=== 场景 2：目标过大触发 MaxSteps 防死循环保护 ===")
	var loopErr error
	for _, err := range eng.Stream(ctx, []superstep.Write{
		{Channel: "target", Value: 1000},
		{Channel: "progress", Value: 0},
		{Channel: "to_planner", Value: struct{}{}},
	}, superstep.WithMaxSteps(5)) {
		if err != nil {
			loopErr = err
			break
		}
	}
	if errors.Is(loopErr, superstep.ErrMaxStepsExceeded) {
		fmt.Println("安全拦截:", loopErr)
	} else {
		log.Fatalf("预期 ErrMaxStepsExceeded，实际得到: %v", loopErr)
	}
}
