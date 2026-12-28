package channel

import "fmt"

// Barrier 是“汇聚屏障”通道（对应 LangGraph 的 NamedBarrierValue）。
// 它会一直等待，直到预设的 expected 集合中每一个 key 都至少被写入过一次
// （这些 key 既可以在同一个超步里到达，也可以在不同的超步里陆续到达）。
//
// 当所有预期 key 都集齐时，Barrier 会在该超步返回 changed=true 从而触发下游汇聚节点；
// 紧接着在下一个超步屏障处，Barrier 会自动清空已见集合，为下一轮循环（如果有环）做好准备。
type Barrier[T comparable] struct {
	expected map[T]struct{}
	seen     map[T]struct{}
	ready    bool
}

// NewBarrier 创建一个等待所有 expected 标识到达后才触发的 Barrier 通道。
func NewBarrier[T comparable](expected ...T) *Barrier[T] {
	if len(expected) == 0 {
		panic("channel: Barrier requires at least one expected value")
	}
	exp := make(map[T]struct{}, len(expected))
	for _, v := range expected {
		exp[v] = struct{}{}
	}
	return &Barrier[T]{
		expected: exp,
		seen:     make(map[T]struct{}, len(exp)),
	}
}

func (c *Barrier[T]) Update(values []any) (bool, error) {
	// 如果上一超步已经集齐并触发过，本超步先重置状态，再处理可能新到达的值。
	if c.ready {
		clear(c.seen)
		c.ready = false
	}
	if len(values) == 0 {
		return false, nil
	}

	// 先校验所有元素类型与合法性，避免部分写入污染 seen 集合。
	typed := make([]T, len(values))
	for i, raw := range values {
		v, ok := raw.(T)
		if !ok {
			var zero T
			return false, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, raw)
		}
		if _, exists := c.expected[v]; !exists {
			return false, fmt.Errorf("%w: unexpected barrier key %v", ErrInvalidUpdate, v)
		}
		typed[i] = v
	}

	for _, v := range typed {
		c.seen[v] = struct{}{}
	}

	if len(c.seen) == len(c.expected) {
		c.ready = true
		return true, nil
	}
	return false, nil
}

func (c *Barrier[T]) Get() (any, bool) {
	if !c.ready {
		return nil, false
	}
	return struct{}{}, true
}

func (c *Barrier[T]) Empty() Channel {
	keys := make([]T, 0, len(c.expected))
	for k := range c.expected {
		keys = append(keys, k)
	}
	return NewBarrier(keys...)
}

// BarrierState 是 Barrier 通道导出给 Checkpoint 的快照结构。
// 字段保持导出（首字母大写），便于 gob/json 等持久化编解码器直接序列化。
type BarrierState[T comparable] struct {
	Seen  []T
	Ready bool
}

func (c *Barrier[T]) Checkpoint() (any, bool) {
	if len(c.seen) == 0 && !c.ready {
		return nil, false
	}
	seen := make([]T, 0, len(c.seen))
	for k := range c.seen {
		seen = append(seen, k)
	}
	return BarrierState[T]{Seen: seen, Ready: c.ready}, true
}

func (c *Barrier[T]) Restore(state any) error {
	clear(c.seen)
	c.ready = false
	if state == nil {
		return nil
	}
	s, ok := state.(BarrierState[T])
	if !ok {
		return fmt.Errorf("%w: invalid barrier checkpoint state %T", ErrTypeMismatch, state)
	}
	for _, k := range s.Seen {
		c.seen[k] = struct{}{}
	}
	c.ready = s.Ready
	return nil
}
