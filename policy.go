package superstep

import (
	"context"
	"math"
	"time"
)

// RetryPolicy 定义单个节点执行失败后的自动重试策略（指数退避）。
//
// 典型场景：节点内调用外部 HTTP 接口、数据库或大模型 API 时遇到瞬时网络抖动、429 限流，
// 可以通过 RetryPolicy 自动重试，而不会立刻中断整个超步图。
// 注意：Interrupt() 触发的人工中断信号和 context.Canceled / DeadlineExceeded 永远不会触发重试。
type RetryPolicy struct {
	// MaxAttempts 表示最大总尝试次数（包含首次执行）。
	// 例如 MaxAttempts = 3 表示“首次失败后最多再重试 2 次”。<= 1 表示不重试。
	MaxAttempts int

	// InitialInterval 是第一次重试前的等待时间（默认 100ms）。
	InitialInterval time.Duration

	// BackoffFactor 是每次重试的退避倍数（默认 2.0，即指数退避）。
	BackoffFactor float64

	// MaxInterval 限制单次重试等待时间的上限（默认 10s）。
	MaxInterval time.Duration

	// RetryOn 可选的错误过滤函数，返回 true 表示该错误允许重试。
	// 若为 nil，则除中断信号和 context 取消外的任何非 nil 错误都会重试。
	RetryOn func(err error) bool
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 1
	}
	if p.InitialInterval <= 0 {
		p.InitialInterval = 100 * time.Millisecond
	}
	if p.BackoffFactor < 1 {
		p.BackoffFactor = 2.0
	}
	if p.MaxInterval <= 0 {
		p.MaxInterval = 10 * time.Second
	}
	return p
}

// delay 计算第 attempt 次失败（从 1 开始计数）后需要等待的时长。
func (p RetryPolicy) delay(attempt int) time.Duration {
	mult := math.Pow(p.BackoffFactor, float64(attempt-1))
	d := time.Duration(float64(p.InitialInterval) * mult)
	if d > p.MaxInterval || d < 0 {
		return p.MaxInterval
	}
	return d
}

// Middleware 拦截节点执行的函数签名（类似 HTTP 中间件 / gRPC Interceptor）。
// 调用方可以在 next(ctx, in) 前后织入：日志打印、耗时监控、Tracing、Panic 兜底、限流或参数校验等横切能力。
//
// 示例：
//
//	func logMiddleware(nodeName string, next superstep.NodeFunc) superstep.NodeFunc {
//	    return func(ctx context.Context, in superstep.Input) (superstep.Result, error) {
//	        start := time.Now()
//	        res, err := next(ctx, in)
//	        log.Printf("node=%s step=%d cost=%v err=%v", nodeName, in.Step, time.Since(start), err)
//	        return res, err
//	    }
//	}
type Middleware func(nodeName string, next NodeFunc) NodeFunc

// sleepWithContext 等待指定时长，若期间 ctx 被取消则立即返回 ctx.Err()。
func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
