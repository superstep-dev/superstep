// Package superstep 实现了一个零外部依赖的 Go Pregel / BSP（整体同步并行）状态图执行引擎。
//
// 整个引擎围绕三个核心概念运转：
//   - Channel（通道）：存放状态，并定义同一超步收到多个写入时的合并规则；
//   - Node（节点）：订阅通道更新、读取通道只读快照、返回 Write / Send 产出；
//   - Superstep（超步）：按“Plan（挑选本拍就绪节点）→ Execute（并发执行）→ Update（同步屏障归并写入并保存快照）”循环推进。
package superstep

// Write 表示节点在超步中产出的一条状态变更指令：向名为 Channel 的通道写入 Value。
// 节点执行期间不会直接修改通道，所有 Write 都会暂存，直到超步屏障处统一按确定顺序归并。
type Write struct {
	Channel string
	Value   any
}

// Send 表示向目标节点动态派发一个任务，携带专属入参 Input，将在下一个超步中执行。
// 当一个节点返回多条 Send（甚至指向同一个 Node）时，这些任务会在下一个超步里并发执行，
// 是实现 Map-Reduce 扇出、动态分支以及并发 Tool Call 的核心原语。
type Send struct {
	Node  string
	Input any
}

// Result 是节点执行函数（NodeFunc）的返回值。
//   - Writes：在本超步结束的屏障处写入对应通道；
//   - Sends：调度到下一个超步动态执行的任务列表。
type Result struct {
	Writes []Write
	Sends  []Send
}
