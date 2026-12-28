package superstep

import (
	"fmt"
	"slices"

	"github.com/superstep-dev/superstep/channel"
)

// Spec 描述一张 Pregel 状态图的静态拓扑定义：由哪些状态通道（Channels）和哪些计算节点（Nodes）组成。
type Spec struct {
	Channels map[string]channel.Channel
	Nodes    []Node
}

// Engine 是经过校验、编译后的不可变 Pregel 运行时实例。
// Engine 自身不保存任何一次运行的动态状态，因此可以安全地被多个 goroutine 同时并发调用 Run / Stream。
type Engine struct {
	channelSpecs map[string]channel.Channel
	channelOrder []string // 排序后的通道名列表，确保每轮 Update 和 Snapshot 遍历顺序 100% 确定
	nodes        []Node   // 按注册顺序保存的节点列表，确保同超步并发写入按确定顺序归并
	nodeByName   map[string]int
}

// New 校验 Spec 合法性并构造一个不可变的 Engine。
// 校验内容包括：通道/节点非空且名称唯一、Node.Run 非 nil、Triggers 和 Reads 引用的通道必须存在。
func New(spec Spec) (*Engine, error) {
	if len(spec.Channels) == 0 {
		return nil, fmt.Errorf("%w: at least one channel is required", ErrInvalidGraph)
	}
	if len(spec.Nodes) == 0 {
		return nil, fmt.Errorf("%w: at least one node is required", ErrInvalidGraph)
	}

	channelSpecs := make(map[string]channel.Channel, len(spec.Channels))
	channelOrder := make([]string, 0, len(spec.Channels))
	for name, ch := range spec.Channels {
		if name == "" {
			return nil, fmt.Errorf("%w: channel name must not be empty", ErrInvalidGraph)
		}
		if ch == nil {
			return nil, fmt.Errorf("%w: channel %q must not be nil", ErrInvalidGraph, name)
		}
		// 统一存一份空白原型，每次运行时通过 Empty() 克隆出隔离实例。
		channelSpecs[name] = ch.Empty()
		channelOrder = append(channelOrder, name)
	}
	slices.Sort(channelOrder)

	nodes := make([]Node, len(spec.Nodes))
	nodeByName := make(map[string]int, len(spec.Nodes))
	for i, n := range spec.Nodes {
		if n.Name == "" {
			return nil, fmt.Errorf("%w: node name must not be empty", ErrInvalidGraph)
		}
		if _, dup := nodeByName[n.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate node %q", ErrInvalidGraph, n.Name)
		}
		if n.Run == nil {
			return nil, fmt.Errorf("%w: node %q has nil Run function", ErrInvalidGraph, n.Name)
		}
		for _, trig := range n.Triggers {
			if _, ok := channelSpecs[trig]; !ok {
				return nil, fmt.Errorf("%w: node %q trigger references %q", ErrUnknownChannel, n.Name, trig)
			}
		}
		for _, r := range n.Reads {
			if _, ok := channelSpecs[r]; !ok {
				return nil, fmt.Errorf("%w: node %q reads reference %q", ErrUnknownChannel, n.Name, r)
			}
		}

		// 防御性拷贝切片与指针配置，防止外部后续修改 Spec 影响已编译的 Engine。
		var retryCopy *RetryPolicy
		if n.Retry != nil {
			cp := *n.Retry
			retryCopy = &cp
		}
		copied := Node{
			Name:     n.Name,
			Triggers: slices.Clone(n.Triggers),
			Reads:    slices.Clone(n.Reads),
			Retry:    retryCopy,
			Timeout:  n.Timeout,
			Run:      n.Run,
		}
		nodes[i] = copied
		nodeByName[n.Name] = i
	}

	return &Engine{
		channelSpecs: channelSpecs,
		channelOrder: channelOrder,
		nodes:        nodes,
		nodeByName:   nodeByName,
	}, nil
}

// ChannelNames 返回按字典序排列的所有已注册通道名称副本。
func (e *Engine) ChannelNames() []string {
	return slices.Clone(e.channelOrder)
}

// NodeNames 返回按注册顺序排列的所有节点名称副本。
func (e *Engine) NodeNames() []string {
	out := make([]string, len(e.nodes))
	for i, n := range e.nodes {
		out[i] = n.Name
	}
	return out
}
