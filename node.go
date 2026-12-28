package superstep

import (
	"context"
	"time"
)

// Input 是节点在某一超步执行时收到的只读输入上下文。
// 同一个超步内并发执行的所有节点，看到的都是超步开始前冻结的同一份状态快照，彼此互不干扰。
type Input struct {
	// Values 包含该节点声明的 Reads 通道快照（若 Reads 为空，则暴露所有非空通道）。
	// 仅包含当前有值的通道；空通道不会出现在 map 中。
	Values map[string]any

	// SendPayload 当且仅当该任务是通过 Send 动态派发时，存放 Send.Input 携带的专属数据。
	SendPayload any

	// IsSend 标识本次调用是由动态 Send 触发（true），还是由订阅的 Channel 版本更新触发（false）。
	IsSend bool

	// Step 是当前正在执行的超步编号（从 1 开始递增）。
	Step int
}

// Get 是从 Input.Values 读取指定通道值的泛型辅助函数，避免业务代码里手写繁琐的类型断言。
func Get[T any](in Input, ch string) (T, bool) {
	raw, ok := in.Values[ch]
	if !ok {
		var zero T
		return zero, false
	}
	v, ok := raw.(T)
	return v, ok
}

// NodeFunc 是节点的执行回调函数签名。
// 实现时应把 Input 视为只读，所有状态变更都通过返回的 Result（Writes / Sends）表达。
type NodeFunc func(ctx context.Context, in Input) (Result, error)

// Node 定义了 Pregel 图中的一个计算节点。
type Node struct {
	// Name 是节点在同一个 Engine 内的唯一名称。
	Name string

	// Triggers 声明该节点订阅的触发通道列表：只要其中任意一个通道的版本号高于
	// 该节点上次运行时见过的版本号，引擎就会在下一超步唤醒此节点。
	// 若 Triggers 为空，该节点不会被动触发，但仍可通过 Send 动态调用（如 Map-Reduce 的 worker 节点）。
	Triggers []string

	// Reads 声明该节点需要读取哪些通道的值；留空表示默认读取全部非空通道。
	// 在大型图里显式声明 Reads 可以减少每次快照复制的开销，也让节点的数据依赖更清晰。
	Reads []string

	// Retry 为该节点配置可选的失败重试策略（若为 nil，则使用 RunConfig 里的默认重试策略或直接失败）。
	Retry *RetryPolicy

	// Timeout 为该节点单次执行设置可选超时时间（<= 0 表示不额外限制，沿用父 ctx 超时）。
	Timeout time.Duration

	// Run 是节点的实际业务逻辑。
	Run NodeFunc
}
