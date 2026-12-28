// Package channel 定义了 Pregel / Superstep 运行时的状态通道抽象与内置实现。
//
// 在 Pregel 模型里，节点之间不直接互相传参，而是通过“通道（Channel）”交换数据：
// 1. 节点执行前，从自己声明读取（Reads）的通道获取一份只读快照；
// 2. 节点执行后，将结果封装为 Write 列表返回，并不直接修改通道；
// 3. 在每个超步（Superstep）结束的同步屏障（Barrier）处，引擎把本轮所有写入按确定顺序交给通道的 Update 方法合并。
package channel

import "errors"

var (
	// ErrInvalidUpdate 表示单个超步内收到了违反通道语义的写入集合
	// （例如：向只允许单写的 LastValue 通道写入了多个值，或向 Barrier 写入了未声明的 key）。
	ErrInvalidUpdate = errors.New("channel: invalid update")

	// ErrTypeMismatch 表示写入值的类型与通道声明的泛型类型 T 不匹配。
	ErrTypeMismatch = errors.New("channel: type mismatch")
)

// Channel 是状态通道的统一抽象接口。
// 之所以用非泛型接口包装泛型实现（如 LastValue[T]），是因为同一张图里往往同时存在
// int、string、[]Message 等多种不同类型的通道，引擎需要用统一的 map[string]Channel 管理它们。
type Channel interface {
	// Update 在超步屏障处被引擎调用，用于应用本轮指向该通道的所有写入值。
	//
	// 重要设计：即使本轮没有任何节点写入该通道，引擎在超步结束时仍会传入空切片（len(values) == 0），
	// 用来通知“一个超步已经结束”。阅后即焚通道（EphemeralValue）和非累加 Topic 正是借此清空旧值。
	//
	// 返回值 changed 为 true 时，引擎会将该通道的版本号 +1，从而在下一超步唤醒订阅了此通道的节点。
	Update(values []any) (changed bool, err error)

	// Get 返回通道当前持有的值。若通道为空，返回 (nil, false)。
	Get() (any, bool)

	// Empty 返回一个同类型、同配置但状态为空的新通道实例。
	// 每次 Engine.Run 启动新会话时，都会调用 Empty() 克隆出一份干净的运行态通道，确保并发运行互不干扰。
	Empty() Channel

	// Checkpoint 导出通道当前内部状态用于持久化快照。若通道为空，返回 (nil, false)。
	Checkpoint() (any, bool)

	// Restore 从之前 Checkpoint 导出的状态中恢复通道内容。当 state == nil 时重置为空。
	Restore(state any) error
}
