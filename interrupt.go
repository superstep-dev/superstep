package superstep

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// InterruptInfo 描述一次触发暂停的中断点详情，涵盖静态断点（before/after）和动态断点（dynamic）。
type InterruptInfo struct {
	// Node 是触发暂停或被断点拦住的节点名称。
	Node string
	// Value 是节点内调用 Interrupt(ctx, value) 时传入的负载（例如审批提示语）；静态断点为 nil。
	Value any
	// Resumable 表示当前运行是否挂载了 Checkpointer，即能否在稍后恢复继续执行。
	Resumable bool
	// When 标识中断类型："before"（静态前断点）、"after"（静态后断点）或 "dynamic"（节点内动态中断）。
	When string
}

// InterruptError 在执行因中断暂停时由 Run / Stream 返回。
// 调用方可以使用 IsInterrupt(err) 或 errors.As(err, &ie) 识别并取出暂停信息。
type InterruptError struct {
	Interrupts   []InterruptInfo
	Step         int
	CheckpointID string
}

func (e *InterruptError) Error() string {
	if len(e.Interrupts) == 1 {
		in := e.Interrupts[0]
		return fmt.Sprintf("superstep: interrupted (%s) at node %q step %d", in.When, in.Node, e.Step)
	}
	return fmt.Sprintf("superstep: interrupted at %d node(s) on step %d", len(e.Interrupts), e.Step)
}

// IsInterrupt 判断 err 是否为（或包裹了）*InterruptError，若是则返回该指针与 true。
func IsInterrupt(err error) (*InterruptError, bool) {
	var ie *InterruptError
	if errors.As(err, &ie) {
		return ie, true
	}
	return nil, false
}

// dynamicInterruptSignal 是 Interrupt(ctx, payload) 返回的内部哨兵错误，
// 用于把暂停信号沿正常 error 返回路径传递给引擎调度器，而非用 panic 打断控制流。
type dynamicInterruptSignal struct {
	value any
}

func (d *dynamicInterruptSignal) Error() string {
	return "superstep: dynamic interrupt"
}

type resumeCtxKey struct{}

// resumeState 随单次节点执行上下文传递，按调用顺序依次吐出之前和本次传入的恢复值。
type resumeState struct {
	values []any
	idx    int
}

func withResumeValues(ctx context.Context, values []any) context.Context {
	if len(values) == 0 {
		return ctx
	}
	return context.WithValue(ctx, resumeCtxKey{}, &resumeState{
		values: slices.Clone(values),
	})
}

// Interrupt 允许节点在执行过程中主动暂停，并把 payload（例如审批问题、表单参数）通过 *InterruptError
// 抛给外部调用方，实现人机协同（Human-in-the-Loop）。
//
// 工作原理（与 LangGraph 的 interrupt() 语义一致）：
//  1. 首次执行到 Interrupt(ctx, payload) 时，返回内部中断错误，节点只需直接把该 err 返回给引擎；
//  2. 引擎拦截该信号，保留当前超步之前已落盘的快照（以及同超步已跑完兄弟节点的 PendingWrites）并退出；
//  3. 外部拿到用户反馈后，用 WithResume(val) 再次调用 Run / Stream，该节点会重新从头执行，
//     此时 Interrupt(ctx, payload) 不再报错，而是直接返回 (val, nil) 让节点继续往下跑；
//  4. 同一个节点内部甚至可以顺序调用多次 Interrupt()，引擎会自动记录每次已消费的恢复值。
func Interrupt(ctx context.Context, payload any) (any, error) {
	if rs, ok := ctx.Value(resumeCtxKey{}).(*resumeState); ok && rs.idx < len(rs.values) {
		val := rs.values[rs.idx]
		rs.idx++
		return val, nil
	}
	return nil, &dynamicInterruptSignal{value: payload}
}
