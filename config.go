package superstep

import (
	"errors"

	"github.com/superstep-dev/superstep/checkpoint"
)

var (
	// ErrMaxStepsExceeded 表示执行达到 RunConfig.MaxSteps 上限仍未停机（用于防止带环图死循环）。
	ErrMaxStepsExceeded = errors.New("superstep: max steps exceeded")

	// ErrInvalidGraph 表示构造 Engine 时传入的 Spec（通道或节点拓扑）校验不通过。
	ErrInvalidGraph = errors.New("superstep: invalid graph definition")

	// ErrInvalidConfig 表示调用 Run / Stream 时传入的运行选项不合法或不完整。
	ErrInvalidConfig = errors.New("superstep: invalid run configuration")

	// ErrUnknownChannel 表示节点引用或写入了未在 Spec.Channels 中注册的通道名。
	ErrUnknownChannel = errors.New("superstep: unknown channel")

	// ErrUnknownNode 表示动态 Send 指向了未在 Spec.Nodes 中注册的节点名。
	ErrUnknownNode = errors.New("superstep: unknown node")
)

const (
	// DefaultMaxSteps 是默认的单次运行最大超步数（对标 LangGraph 默认 recursion_limit=25）。
	DefaultMaxSteps = 25
)

// RunConfig 控制单次 Engine.Run 或 Engine.Stream 的运行参数。
type RunConfig struct {
	// MaxSteps 限制本次调用最多执行的超步数；为 0 时使用 DefaultMaxSteps。
	MaxSteps int

	// MaxConcurrency 限制同一超步内最多同时运行的节点 goroutine 数；<= 0 表示不限制。
	MaxConcurrency int

	// Checkpointer 开启超步边界持久化快照；设置后必须同时提供非空的 ThreadID。
	Checkpointer checkpoint.Saver

	// ThreadID 标识本次执行所属的会话或工作流线程 ID。
	ThreadID string

	// CheckpointID 可选，用于把启动状态锚定到某个历史快照，实现时间旅行回放或状态分叉。
	CheckpointID string

	// Metadata 附加到本次运行产生的所有 Checkpoint 上的自定义元信息。
	Metadata map[string]any

	// InterruptBefore 静态前断点：在这些节点执行之前暂停运行（传 "*" 表示所有节点前都暂停）。
	InterruptBefore []string

	// InterruptAfter 静态后断点：在这些节点完成所在超步并保存 Checkpoint 后暂停（传 "*" 表示所有节点后都暂停）。
	InterruptAfter []string

	// DefaultRetry 为未单独设置 Node.Retry 的节点提供全局默认重试策略。
	DefaultRetry *RetryPolicy

	// Middlewares 按传入顺序包裹每个节点的执行函数（第一个传入的位于最外层）。
	Middlewares []Middleware

	// ResumeValue 在恢复动态 Interrupt(ctx, payload) 时传给节点的恢复值。
	ResumeValue any
	hasResume   bool
}

func (c RunConfig) validateAndNormalize() (RunConfig, error) {
	if c.MaxSteps < 0 {
		return c, errors.Join(ErrInvalidConfig, errors.New("MaxSteps must be non-negative"))
	}
	if c.MaxSteps == 0 {
		c.MaxSteps = DefaultMaxSteps
	}
	if c.Checkpointer != nil && c.ThreadID == "" {
		return c, errors.Join(ErrInvalidConfig, errors.New("ThreadID is required when Checkpointer is configured"))
	}
	if c.CheckpointID != "" && c.Checkpointer == nil {
		return c, errors.Join(ErrInvalidConfig, errors.New("Checkpointer is required when CheckpointID is specified"))
	}
	return c, nil
}

// Option 是配置 Run / Stream 行为的函数式选项。
type Option func(*RunConfig)

// WithMaxSteps 设置本次调用允许的最大超步数。
func WithMaxSteps(n int) Option {
	return func(c *RunConfig) {
		c.MaxSteps = n
	}
}

// WithMaxConcurrency 限制同一超步内的最大并发 goroutine 数量。
func WithMaxConcurrency(n int) Option {
	return func(c *RunConfig) {
		c.MaxConcurrency = n
	}
}

// WithCheckpointer 挂载 Checkpoint 存储器，开启断点续跑、容错重试与时间旅行。
func WithCheckpointer(s checkpoint.Saver) Option {
	return func(c *RunConfig) {
		c.Checkpointer = s
	}
}

// WithThreadID 指定本次运行关联的逻辑线程 ID。
func WithThreadID(threadID string) Option {
	return func(c *RunConfig) {
		c.ThreadID = threadID
	}
}

// WithCheckpointID 指定从某条历史 Checkpoint 启动（时间旅行回放/分叉）。
func WithCheckpointID(checkpointID string) Option {
	return func(c *RunConfig) {
		c.CheckpointID = checkpointID
	}
}

// WithMetadata 为本次运行生成的 Checkpoint 附加自定义元信息。
func WithMetadata(meta map[string]any) Option {
	return func(c *RunConfig) {
		c.Metadata = meta
	}
}

// WithInterruptBefore 配置静态前断点：在指定节点执行前暂停。传 "*" 匹配所有节点。
func WithInterruptBefore(nodes ...string) Option {
	return func(c *RunConfig) {
		c.InterruptBefore = append(c.InterruptBefore, nodes...)
	}
}

// WithInterruptAfter 配置静态后断点：在指定节点跑完所在超步并落盘后暂停。传 "*" 匹配所有节点。
func WithInterruptAfter(nodes ...string) Option {
	return func(c *RunConfig) {
		c.InterruptAfter = append(c.InterruptAfter, nodes...)
	}
}

// WithResume 提供恢复值，让之前在节点内触发 Interrupt(ctx, payload) 的位置拿到该值并继续向下执行。
func WithResume(value any) Option {
	return func(c *RunConfig) {
		c.ResumeValue = value
		c.hasResume = true
	}
}

// WithDefaultRetry 设置全局默认节点重试策略（节点自身设置了 Node.Retry 时以节点自身为准）。
func WithDefaultRetry(policy RetryPolicy) Option {
	p := policy
	return func(c *RunConfig) {
		c.DefaultRetry = &p
	}
}

// WithMiddleware 注册一个或多个节点执行中间件（按传入顺序从外到内包裹节点执行）。
func WithMiddleware(mws ...Middleware) Option {
	return func(c *RunConfig) {
		for _, mw := range mws {
			if mw != nil {
				c.Middlewares = append(c.Middlewares, mw)
			}
		}
	}
}
