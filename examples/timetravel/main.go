package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// 本案例演示 FileSaver 磁盘持久化 + 时间旅行（Time-Travel）状态分叉重跑：
//
//  1. 完整跑一遍订单计价流程：calc_subtotal（小计） -> apply_discount（折扣） -> calc_tax（算税）；
//  2. 使用 FileSaver 把每一步快照落盘到临时文件，再重新打开 FileSaver 模拟“进程重启后加载历史”；
//  3. 用 GetStateHistory 查看整条执行历史；
//  4. 回到第 1 步（calc_subtotal 刚算完、apply_discount 还没跑）的快照，
//     用 UpdateState 临时把折扣率从 0.9（9折）改成 0.5（5折），生成一条分叉时间线；
//  5. 从分叉快照继续重跑后续步骤，无需重跑第 1 步！
func main() {
	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"price":    channel.NewEphemeral[float64](),
			"step1_ok": channel.NewEphemeral[struct{}](),
			"step2_ok": channel.NewEphemeral[struct{}](),

			"subtotal": channel.NewLastValue[float64](),
			"discount": channel.NewLastValue[float64](),
			"after_dc": channel.NewLastValue[float64](),
			"total":    channel.NewLastValue[float64](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "calc_subtotal",
				Triggers: []string{"price"},
				Reads:    []string{"price"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					price, _ := superstep.Get[float64](in, "price")
					fmt.Printf("  [执行] calc_subtotal: 原价=%.2f\n", price)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "subtotal", Value: price},
							{Channel: "step1_ok", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "apply_discount",
				Triggers: []string{"step1_ok"},
				Reads:    []string{"subtotal", "discount"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					sub, _ := superstep.Get[float64](in, "subtotal")
					dc, _ := superstep.Get[float64](in, "discount")
					res := sub * dc
					fmt.Printf("  [执行] apply_discount: %.2f * %.2f = %.2f\n", sub, dc, res)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "after_dc", Value: res},
							{Channel: "step2_ok", Value: struct{}{}},
						},
					}, nil
				},
			},
			{
				Name:     "calc_tax",
				Triggers: []string{"step2_ok"},
				Reads:    []string{"after_dc"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					afterDC, _ := superstep.Get[float64](in, "after_dc")
					total := afterDC * 1.1 // 10% 税率
					fmt.Printf("  [执行] calc_tax: %.2f * 1.10 = %.2f\n", afterDC, total)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "total", Value: total},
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
	tmpDir, err := os.MkdirTemp("", "superstep-timetravel-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)
	cpFile := filepath.Join(tmpDir, "checkpoints.gob")

	const threadID = "order-2026"

	fmt.Println("=== 1. 原始时间线（原价 200，9 折） ===")
	saver1, err := checkpoint.NewFileSaver(cpFile)
	if err != nil {
		log.Fatal(err)
	}
	var out1 map[string]any
	for ev, err := range eng.Stream(ctx, []superstep.Write{
		{Channel: "price", Value: 200.0},
		{Channel: "discount", Value: 0.9},
	},
		superstep.WithCheckpointer(saver1),
		superstep.WithThreadID(threadID),
	) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			out1 = ev.Values
		}
	}
	fmt.Printf("原始时间线最终应付: %.2f\n", out1["total"])

	fmt.Println("\n=== 2. 模拟进程重启：重新从磁盘加载历史快照 ===")
	saver2, err := checkpoint.NewFileSaver(cpFile)
	if err != nil {
		log.Fatal(err)
	}
	history, err := eng.GetStateHistory(ctx, saver2, threadID, 0)
	if err != nil {
		log.Fatal(err)
	}
	var step1CP string
	for _, snap := range history {
		fmt.Printf("  step=%d id=..%s source=%v next=%v values=%v\n",
			snap.Step, snap.CheckpointID[len(snap.CheckpointID)-12:], snap.Metadata["source"], snap.Next, snap.Values)
		if snap.Step == 1 && snap.Metadata["source"] == "loop" {
			step1CP = snap.CheckpointID
		}
	}

	fmt.Println("\n=== 3. 时间旅行：回到 step=1，把折扣改成 0.5（5 折）并分叉重跑 ===")
	forkedCP, err := eng.UpdateState(ctx, saver2, threadID, step1CP, []superstep.Write{
		{Channel: "discount", Value: 0.5},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("生成分叉快照: ..%s（注意接下来不会重跑 calc_subtotal）\n", forkedCP[len(forkedCP)-12:])

	var out2 map[string]any
	for ev, err := range eng.Stream(ctx,
		nil, // 不传新输入，直接从分叉快照继续往下走
		superstep.WithCheckpointer(saver2),
		superstep.WithThreadID(threadID),
		superstep.WithCheckpointID(forkedCP),
	) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			out2 = ev.Values
		}
	}
	fmt.Printf("分叉时间线最终应付: %.2f\n", out2["total"])
}
