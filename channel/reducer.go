package channel

import "fmt"

// ReduceFunc 定义如何将一条新写入（update）归并到当前累积值（current）中。
// 例如：切片追加（append）、整数求和、Map 合并等。
// 注意：为避免共享底层数组导致并发读取污染，建议 reducer 返回新值而不是原地修改 current。
type ReduceFunc[T any] func(current, update T) T

// BinaryOp 是通用归约通道（Reducer 通道）。
// 与 LastValue 不同，它允许同一超步内多个并发节点同时写入，引擎会按确定的任务顺序依次调用 reducer 合并。
type BinaryOp[T any] struct {
	reducer ReduceFunc[T]
	initial func() T
	val     T
	set     bool
}

// NewReducer 创建一个使用指定归约函数的 BinaryOp 通道。
// 未设置初始值时，第一次收到的写入会直接成为当前值，后续写入再通过 reducer 归并。
func NewReducer[T any](reducer ReduceFunc[T]) *BinaryOp[T] {
	if reducer == nil {
		panic("channel: reducer function must not be nil")
	}
	return &BinaryOp[T]{reducer: reducer}
}

// NewReducerWithInit 创建一个带初始值工厂函数的 BinaryOp 通道。
// 之所以传入 func() T 而不是直接传值 T，是为了每次 Empty() 克隆通道时都能构造全新的切片/Map，避免共享引用。
func NewReducerWithInit[T any](initFn func() T, reducer ReduceFunc[T]) *BinaryOp[T] {
	if reducer == nil {
		panic("channel: reducer function must not be nil")
	}
	if initFn == nil {
		panic("channel: initFn must not be nil")
	}
	return &BinaryOp[T]{
		reducer: reducer,
		initial: initFn,
		val:     initFn(),
		set:     true,
	}
}

func (c *BinaryOp[T]) Update(values []any) (bool, error) {
	if len(values) == 0 {
		return false, nil
	}
	// 先做全量类型校验，全部通过后再修改内部状态，保证更新失败时通道状态具备原子性（不会半更新）。
	typed := make([]T, len(values))
	for i, raw := range values {
		v, ok := raw.(T)
		if !ok {
			var zero T
			return false, fmt.Errorf("%w: expected %T, got %T", ErrTypeMismatch, zero, raw)
		}
		typed[i] = v
	}

	for _, v := range typed {
		if !c.set {
			c.val = v
			c.set = true
		} else {
			c.val = c.reducer(c.val, v)
		}
	}
	return true, nil
}

func (c *BinaryOp[T]) Get() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *BinaryOp[T]) Empty() Channel {
	if c.initial != nil {
		return NewReducerWithInit(c.initial, c.reducer)
	}
	return NewReducer(c.reducer)
}

func (c *BinaryOp[T]) Checkpoint() (any, bool) {
	if !c.set {
		return nil, false
	}
	return c.val, true
}

func (c *BinaryOp[T]) Restore(state any) error {
	if state == nil {
		if c.initial != nil {
			c.val = c.initial()
			c.set = true
		} else {
			var zero T
			c.val = zero
			c.set = false
		}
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
