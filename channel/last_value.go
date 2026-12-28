package channel

import "fmt"

// LastValue 保存最近一次写入的值（类似普通变量，覆盖更新）。
//
// 约束：在同一个超步里，最多只允许有 1 个节点向它写入；如果同一步有多个节点并发写入，
// 说明发生了写冲突，会直接返回 ErrInvalidUpdate，避免并发竞态导致结果不确定。
type LastValue[T any] struct {
	val T
	set bool
}

// NewLastValue 创建一个空的 LastValue 通道。
func NewLastValue[T any]() *LastValue[T] {
	return &LastValue[T]{}
}

func (c *LastValue[T]) Update(values []any) (bool, error) {
	// 本轮无写入时，LastValue 保持原值不变，且不推进版本号。
	if len(values) == 0 {
		return false, nil
	}
	if len(values) > 1 {
		return false, fmt.Errorf("%w: LastValue accepts at most 1 value per superstep, got %d", ErrInvalidUpdate, len(values))
	}
	v, ok := values[0].(T)
	if !ok {
		var zero T
		return false, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, values[0])
	}
	c.val = v
	c.set = true
	return true, nil
}

func (c *LastValue[T]) Get() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *LastValue[T]) Empty() Channel {
	return NewLastValue[T]()
}

func (c *LastValue[T]) Checkpoint() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *LastValue[T]) Restore(state any) error {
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
