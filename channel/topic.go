package channel

import "fmt"

// Topic 是一个发布/订阅列表通道，把同一超步收到的所有写入按确定顺序收集到切片中。
//   - 当 accumulate == false：每过一个超步都会重置，仅保留本轮刚发布的条目（类似事件总线）。
//   - 当 accumulate == true：跨超步不断追加，保留整个运行期间的所有历史条目（类似消息日志）。
type Topic[T any] struct {
	values     []T
	accumulate bool
}

// NewTopic 创建一个 Topic 通道。
// accumulate 控制是否在跨超步之间持续累加写入值。
func NewTopic[T any](accumulate bool) *Topic[T] {
	return &Topic[T]{accumulate: accumulate}
}

func (c *Topic[T]) Update(values []any) (bool, error) {
	if !c.accumulate {
		if len(values) == 0 {
			c.values = nil
			return false, nil
		}
		typed, err := castSlice[T](values)
		if err != nil {
			return false, err
		}
		c.values = typed
		return true, nil
	}

	if len(values) == 0 {
		return false, nil
	}
	typed, err := castSlice[T](values)
	if err != nil {
		return false, err
	}
	c.values = append(c.values, typed...)
	return true, nil
}

func (c *Topic[T]) Get() (any, bool) {
	if len(c.values) == 0 {
		return nil, false
	}
	// 返回切片副本，防止下游节点修改切片内容而污染通道内部状态。
	cp := make([]T, len(c.values))
	copy(cp, c.values)
	return cp, true
}

func (c *Topic[T]) Empty() Channel {
	return NewTopic[T](c.accumulate)
}

func (c *Topic[T]) Checkpoint() (any, bool) {
	return c.Get()
}

func (c *Topic[T]) Restore(state any) error {
	if state == nil {
		c.values = nil
		return nil
	}
	v, ok := state.([]T)
	if !ok {
		var zero []T
		return fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, state)
	}
	cp := make([]T, len(v))
	copy(cp, v)
	c.values = cp
	return nil
}

func castSlice[T any](raw []any) ([]T, error) {
	out := make([]T, len(raw))
	for i, item := range raw {
		v, ok := item.(T)
		if !ok {
			var zero T
			return nil, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, item)
		}
		out[i] = v
	}
	return out, nil
}
