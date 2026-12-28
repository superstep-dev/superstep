package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/superstep-dev/superstep"
	"github.com/superstep-dev/superstep/channel"
)

type wordCount struct {
	DocID int
	Words int
}

// 本案例演示动态扇出（Send）+ 并发限流（WithMaxConcurrency）+ 确定性归约（Reducer）实现 Map-Reduce。
//
// 执行流程：
//
//	Superstep 1: split 节点收到 N 篇文档，动态发出 N 条 Send("count_words", doc)
//	Superstep 2: N 个 count_words 任务并发执行（受 WithMaxConcurrency(2) 控制同时最多跑 2 个）
//	             所有 worker 完成后，在屏障处按 Send 顺序把结果归并进 counts 通道
//	Superstep 3: summarize 节点订阅 counts，计算总词数并输出最终报告
//
// 同样这套机制，在上层 Agent 框架里就是“LLM 一次发出多个并发 Tool Call，全部执行完汇总回 LLM”。
func main() {
	type docTask struct {
		ID   int
		Body string
	}

	eng, err := superstep.New(superstep.Spec{
		Channels: map[string]channel.Channel{
			"docs": channel.NewEphemeral[[]string](),
			"counts": channel.NewReducer(func(cur, upd []wordCount) []wordCount {
				return append(append([]wordCount(nil), cur...), upd...)
			}),
			"report": channel.NewLastValue[string](),
		},
		Nodes: []superstep.Node{
			{
				Name:     "split",
				Triggers: []string{"docs"},
				Reads:    []string{"docs"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					docs, _ := superstep.Get[[]string](in, "docs")
					sends := make([]superstep.Send, len(docs))
					for i, body := range docs {
						sends[i] = superstep.Send{
							Node:  "count_words",
							Input: docTask{ID: i + 1, Body: body},
						}
					}
					fmt.Printf("[Step %d] split 节点向 count_words 动态扇出 %d 个任务\n", in.Step, len(sends))
					return superstep.Result{Sends: sends}, nil
				},
			},
			{
				// 注意：count_words 没有配置 Triggers，它完全通过 Send 动态调度。
				Name: "count_words",
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					task := in.SendPayload.(docTask)
					// 故意让编号小的任务耗时更久，验证最终归并结果依然严格按 Send 顺序排列（1, 2, 3, 4）。
					time.Sleep(time.Duration(5-task.ID) * 15 * time.Millisecond)

					n := len(strings.Fields(task.Body))
					fmt.Printf("[Step %d] count_words(doc#%d) 统计完成: %d 个词\n", in.Step, task.ID, n)
					return superstep.Result{
						Writes: []superstep.Write{
							{Channel: "counts", Value: []wordCount{{DocID: task.ID, Words: n}}},
						},
					}, nil
				},
			},
			{
				Name:     "summarize",
				Triggers: []string{"counts"},
				Reads:    []string{"counts"},
				Run: func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
					items, _ := superstep.Get[[]wordCount](in, "counts")
					total := 0
					for _, item := range items {
						total += item.Words
					}
					report := fmt.Sprintf("共处理 %d 篇文档，明细(按确定顺序)=%v，总词数=%d", len(items), items, total)
					return superstep.Result{
						Writes: []superstep.Write{{Channel: "report", Value: report}},
					}, nil
				},
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	docs := []string{
		"go makes concurrent programming clean",
		"pregel executes graphs in supersteps",
		"deterministic barriers prevent race conditions",
		"send enables dynamic fan out",
	}

	var out map[string]any
	for ev, err := range eng.Stream(
		context.Background(),
		[]superstep.Write{{Channel: "docs", Value: docs}},
		superstep.WithMaxConcurrency(2), // 限制同一拍最多 2 个 worker 并发跑
	) {
		if err != nil {
			log.Fatal(err)
		}
		if ev.Kind == superstep.EventStepEnd {
			out = ev.Values
		}
	}
	fmt.Println("\n最终汇总:", out["report"])
}
