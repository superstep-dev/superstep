package channel

import "fmt"

// EphemeralValue 是“阅后即焚”通道：值只存活一个超步。
// 如果下一个超步没有新写入，它会在屏障处收到 Update(nil) 时自动清空。
//
// 典型用途：在 LangGraph / stepgraph 中，节点之间的有向边（A -> B）在底层就会被编译成
// 一个 EphemeralValue 通道——A 跑完发一个信号，下一拍唤醒 B，B 跑完后信号自动消失，不会重复触发。
type EphemeralValue[T any] struct {
	val   T
	set   bool
	guard bool
}

// NewEphemeral 创建一个受保护的阅后即焚通道（同一超步最多允许 1 次写入）。
func NewEphemeral[T any]() *EphemeralValue[T] {
	return &EphemeralValue[T]{guard: true}
}

// NewEphemeralUnguarded 创建一个允许多次写入的阅后即焚通道，同一步多写时按确定顺序保留最后一个值。
func NewEphemeralUnguarded[T any]() *EphemeralValue[T] {
	return &EphemeralValue[T]{guard: false}
}

func (c *EphemeralValue[T]) Update(values []any) (bool, error) {
	if len(values) == 0 {
		if !c.set {
			return false, nil
		}
		// 超步结束且本轮无人写入，自动清空（不递增版本号，避免再次触发下游）。
		var zero T
		c.val = zero
		c.set = false
		return false, nil
	}
	if c.guard && len(values) > 1 {
		return false, fmt.Errorf("%w: EphemeralValue accepts at most 1 value per superstep, got %d", ErrInvalidUpdate, len(values))
	}
	// 校验所有元素类型，确保即使是未加保护的多写模式也能及时暴露类型错误。
	for i := 0; i < len(values)-1; i++ {
		if _, ok := values[i].(T); !ok {
			var zero T
			return false, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, values[i])
		}
	}
	last := values[len(values)-1]
	v, ok := last.(T)
	if !ok {
		var zero T
		return false, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, last)
	}
	c.val = v
	c.set = true
	return true, nil
}

func (c *EphemeralValue[T]) Get() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *EphemeralValue[T]) Empty() Channel {
	return &EphemeralValue[T]{guard: c.guard}
}

func (c *EphemeralValue[T]) Checkpoint() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *EphemeralValue[T]) Restore(state any) error {
	if state == nil {
		var zero T
		c.val = zero
		c.set = false
		return nil
	}
	v, ok := state.(T)
	if !ok {
		var zero T
		return fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, state)
	}
	c.val = v
	c.set = true
	return nil
}
