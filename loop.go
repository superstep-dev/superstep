package superstep

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/superstep-dev/superstep/channel"
	"github.com/superstep-dev/superstep/checkpoint"
)

// Run 同步驱动 Pregel 超步循环，直到没有任何节点被触发（或命中中断/发生错误），
// 最终返回所有非空通道的最新值快照。
func (e *Engine) Run(ctx context.Context, initial []Write, opts ...Option) (map[string]any, error) {
	return e.execute(ctx, initial, opts, nil)
}

// Stream 以 Go 1.23+ 原生迭代器（iter.Seq2）形式流式输出超步执行过程中的全部生命周期事件。
// 调用方只需使用 `for ev, err := range engine.Stream(...)` 消费；随时 break 即可安全提前终止，无 goroutine 泄漏。
func (e *Engine) Stream(ctx context.Context, initial []Write, opts ...Option) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if _, err := e.execute(ctx, initial, opts, yield); err != nil {
			yield(Event{}, err)
		}
	}
}

// execute 是 Run 和 Stream 共用的 Pregel 主循环实现，严格按三阶段推进：
//
//	Step 0（可选）：恢复历史 Checkpoint + 注入外部 initial 写入
//	Loop:
//	  1. Plan   ：结合上一拍的 PendingSends 与通道版本号变化，挑选本拍就绪任务
//	  2. Execute：为每个任务冻结同一份输入快照，并发执行（支持限流、重试、超时、中间件、容错缓存与动态中断）
//	  3. Update ：在同步屏障处按确定顺序把 Writes 合并到通道、推进版本号并保存 Checkpoint
func (e *Engine) execute(
	ctx context.Context,
	initial []Write,
	opts []Option,
	yield func(Event, error) bool,
) (map[string]any, error) {
	var cfg RunConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg, err := cfg.validateAndNormalize()
	if err != nil {
		return nil, err
	}

	emit := func(ev Event) bool {
		if yield == nil {
			return true
		}
		return yield(ev, nil)
	}

	state := e.newRunState()
	var (
		baseStep           int
		lastCheckpointID   string
		pendingSends       []Send
		savedPendingWrites []checkpoint.PendingWrite
		resumedFromCP      bool
	)

	// 准备阶段 A：若挂载了 Checkpointer，尝试加载该 ThreadID 的历史快照（或指定的 CheckpointID）。
	if cfg.Checkpointer != nil {
		tuple, err := cfg.Checkpointer.Get(ctx, cfg.ThreadID, cfg.CheckpointID)
		if err != nil {
			// 全新线程首次运行时 ErrNotFound 是正常情况；但如果显式指定了 CheckpointID 却找不到则必须报错。
			if !errors.Is(err, checkpoint.ErrNotFound) || cfg.CheckpointID != "" {
				return nil, err
			}
		} else {
			if err := state.restore(tuple.Checkpoint); err != nil {
				return nil, fmt.Errorf("restore checkpoint %q: %w", tuple.Checkpoint.ID, err)
			}
			baseStep = tuple.Checkpoint.Step
			lastCheckpointID = tuple.Checkpoint.ID
			pendingSends = fromPendingSends(tuple.Checkpoint.PendingSends)
			savedPendingWrites = tuple.PendingWrites
			resumedFromCP = true
		}
	}

	// 准备阶段 B：将外部传入的 initial Writes 注入通道，作为本轮运行的输入种子。
	if len(initial) > 0 {
		if err := state.applyWrites(initial); err != nil {
			return nil, err
		}
		// 一旦注入了新的外部输入，相当于从此节点开启全新分支，不再沿用之前未完成尝试的 PendingWrites。
		savedPendingWrites = nil
		resumedFromCP = false
		if cfg.Checkpointer != nil {
			cp := state.buildCheckpoint(
				cfg.ThreadID,
				lastCheckpointID,
				baseStep,
				pendingSends,
				mergeMeta(cfg.Metadata, "input"),
			)
			if err := cfg.Checkpointer.Put(ctx, cp); err != nil {
				return nil, fmt.Errorf("save input checkpoint: %w", err)
			}
			lastCheckpointID = cp.ID
		}
	}

	pendingResume := cfg.hasResume

	for stepsExecuted := 1; ; stepsExecuted++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		step := baseStep + stepsExecuted

		// ==================== 阶段 1：PLAN（规划本拍任务） ====================
		tasks, err := e.plan(state, step, pendingSends)
		if err != nil {
			return nil, err
		}
		// 没有任务被触发 => 图已达到不动点，正常停机。
		if len(tasks) == 0 {
			return state.snapshotAll(), nil
		}
		if stepsExecuted > cfg.MaxSteps {
			return nil, fmt.Errorf("%w: limit is %d", ErrMaxStepsExceeded, cfg.MaxSteps)
		}

		// 静态前断点检查（InterruptBefore）：
		// 如果本次调用是从历史 Checkpoint 直接恢复（无新外部输入）且处于第 1 步，说明调用方刚刚确认要跨过该断点，跳过拦截。
		if !(stepsExecuted == 1 && resumedFromCP) && len(cfg.InterruptBefore) > 0 {
			if matched := matchInterruptNodes(tasks, cfg.InterruptBefore, "before", cfg.Checkpointer != nil); len(matched) > 0 {
				ie := &InterruptError{
					Interrupts:   matched,
					Step:         step,
					CheckpointID: lastCheckpointID,
				}
				emit(Event{
					Kind:         EventInterrupt,
					Step:         step,
					CheckpointID: lastCheckpointID,
					Interrupts:   matched,
				})
				return nil, ie
			}
		}

		if !emit(Event{Kind: EventStepStart, Step: step}) {
			return state.snapshotAll(), nil
		}

		// 从上次未完成超步的 PendingWrites 中还原：
		// 1. completedByTask：已成功跑完的兄弟节点产出（直接复用，不重复执行）；
		// 2. priorResumesByTask：单节点多段 Interrupt() 之前已经消费过的 Resume 值。
		completedByTask, priorResumesByTask := indexPendingWrites(savedPendingWrites)
		savedPendingWrites = nil

		// 在启动任何节点前先冻结各自读取的通道快照，保证本超步内所有并发节点看到的都是同一份“旧状态”。
		inputs := make([]Input, len(tasks))
		var toRunIdx []int
		for i, t := range tasks {
			if _, alreadyDone := completedByTask[t.id]; alreadyDone {
				continue
			}
			inputs[i] = Input{
				Values:      state.snapshotFor(t.node),
				SendPayload: t.sendPayload,
				IsSend:      t.isSend,
				Step:        step,
			}
			toRunIdx = append(toRunIdx, i)
		}

		// 按确定的任务顺序发出 EventNodeStart 事件。
		for _, idx := range toRunIdx {
			if !emit(Event{Kind: EventNodeStart, Step: step, Node: tasks[idx].node.Name}) {
				return state.snapshotAll(), nil
			}
		}

		// ==================== 阶段 2：EXECUTE（并发执行本拍任务） ====================
		outcomes := make([]Result, len(tasks))
		for i, t := range tasks {
			if cached, ok := completedByTask[t.id]; ok {
				outcomes[i] = cached
			}
		}

		if len(toRunIdx) > 0 {
			runTasks := make([]task, len(toRunIdx))
			runInputs := make([]Input, len(toRunIdx))
			runResumeValues := make([][]any, len(toRunIdx))
			for j, idx := range toRunIdx {
				tk := tasks[idx]
				runTasks[j] = tk
				runInputs[j] = inputs[idx]

				vals := slices.Clone(priorResumesByTask[tk.id])
				if pendingResume {
					vals = append(vals, cfg.ResumeValue)
				}
				runResumeValues[j] = vals
			}

			// 每个任务一旦执行成功，立刻把产出记入父 Checkpoint 的 PendingWrites，
			// 这样即便同超步其他并发兄弟节点失败或中断，重试时也能跳过已成功节点。
			var onTaskDone func(tk task, res Result) error
			if cfg.Checkpointer != nil && lastCheckpointID != "" {
				parentCP := lastCheckpointID
				onTaskDone = func(tk task, res Result) error {
					pw := encodePendingWrites(tk.id, res)
					return cfg.Checkpointer.PutWrites(ctx, cfg.ThreadID, parentCP, pw)
				}
			}

			runResults, interrupts, execErr := executeTasks(
				ctx,
				runTasks,
				runInputs,
				runResumeValues,
				cfg,
				onTaskDone,
			)
			if execErr != nil {
				return nil, execErr
			}

			if len(interrupts) > 0 {
				// 如果节点在消费完本次 Resume 值后，又命中了同一个节点里的下一个 Interrupt()，
				// 需要把本次消费掉的 Resume 值持久化，确保下次恢复时能直接跨过前面的 Interrupt()。
				if pendingResume && cfg.Checkpointer != nil && lastCheckpointID != "" {
					var resumeWrites []checkpoint.PendingWrite
					for _, in := range interrupts {
						resumeWrites = append(resumeWrites, checkpoint.PendingWrite{
							TaskID: in.taskID,
							Value:  cfg.ResumeValue,
							Resume: true,
						})
					}
					if err := cfg.Checkpointer.PutWrites(ctx, cfg.ThreadID, lastCheckpointID, resumeWrites); err != nil {
						return nil, fmt.Errorf("persist resume values: %w", err)
					}
				}

				infos := make([]InterruptInfo, len(interrupts))
				for i, in := range interrupts {
					infos[i] = InterruptInfo{
						Node:      in.node,
						Value:     in.value,
						Resumable: cfg.Checkpointer != nil,
						When:      "dynamic",
					}
				}
				ie := &InterruptError{
					Interrupts:   infos,
					Step:         step,
					CheckpointID: lastCheckpointID,
				}
				emit(Event{
					Kind:         EventInterrupt,
					Step:         step,
					CheckpointID: lastCheckpointID,
					Interrupts:   infos,
				})
				return nil, ie
			}

			// 本次调用携带的 Resume 值已在本超步消费完毕，后续超步不再复用。
			pendingResume = false

			for j, idx := range toRunIdx {
				outcomes[idx] = runResults[j]
			}
		}

		// 按确定的任务顺序更新节点的已读版本号（VersionsSeen），并归集所有 Writes 和 Sends。
		// 注意：动态 Send 派发的任务不更新该节点的 Triggers 已读版本，以免吞掉独立的通道触发信号。
		var allWrites []Write
		var nextSends []Send
		for i, t := range tasks {
			out := outcomes[i]
			if !t.isSend {
				state.markSeen(t.node)
			}
			allWrites = append(allWrites, out.Writes...)
			nextSends = append(nextSends, out.Sends...)

			if !emit(Event{
				Kind:   EventNodeEnd,
				Step:   step,
				Node:   t.node.Name,
				Writes: out.Writes,
				Sends:  out.Sends,
			}) {
				return state.snapshotAll(), nil
			}
		}

		// ==================== 阶段 3：UPDATE（超步屏障统一归并写入） ====================
		updatedChannels, err := state.applyStepWrites(allWrites)
		if err != nil {
			return nil, err
		}

		if len(updatedChannels) > 0 {
			if !emit(Event{
				Kind:   EventChannelUpdate,
				Step:   step,
				Writes: allWrites,
			}) {
				return state.snapshotAll(), nil
			}
		}

		// 在超步屏障更新完毕后立刻落盘 Checkpoint，作为该步的完整可恢复快照。
		var stepCheckpointID string
		if cfg.Checkpointer != nil {
			cp := state.buildCheckpoint(
				cfg.ThreadID,
				lastCheckpointID,
				step,
				nextSends,
				mergeMeta(cfg.Metadata, "loop"),
			)
			if err := cfg.Checkpointer.Put(ctx, cp); err != nil {
				return nil, fmt.Errorf("save step %d checkpoint: %w", step, err)
			}
			lastCheckpointID = cp.ID
			stepCheckpointID = cp.ID
		}

		if !emit(Event{
			Kind:         EventStepEnd,
			Step:         step,
			Values:       state.snapshotAll(),
			CheckpointID: stepCheckpointID,
		}) {
			return state.snapshotAll(), nil
		}

		pendingSends = nextSends

		// 静态后断点检查（InterruptAfter）：在本超步已落盘后暂停，下次恢复将直接从下一超步继续。
		if len(cfg.InterruptAfter) > 0 {
			if matched := matchInterruptNodes(tasks, cfg.InterruptAfter, "after", cfg.Checkpointer != nil); len(matched) > 0 {
				ie := &InterruptError{
					Interrupts:   matched,
					Step:         step,
					CheckpointID: lastCheckpointID,
				}
				emit(Event{
					Kind:         EventInterrupt,
					Step:         step,
					CheckpointID: lastCheckpointID,
					Interrupts:   matched,
				})
				return nil, ie
			}
		}
	}
}

// runState 持有单次运行的全部可变状态，完全隔离在本次 execute 调用栈中，绝不跨运行共享。
type runState struct {
	engine          *Engine
	channels        map[string]channel.Channel
	channelVersions map[string]uint64
	versionsSeen    map[string]map[string]uint64
}

func (e *Engine) newRunState() *runState {
	channels := make(map[string]channel.Channel, len(e.channelSpecs))
	versions := make(map[string]uint64, len(e.channelSpecs))
	for name, spec := range e.channelSpecs {
		channels[name] = spec.Empty()
		versions[name] = 0
	}
	seen := make(map[string]map[string]uint64, len(e.nodes))
	for _, n := range e.nodes {
		seen[n.Name] = make(map[string]uint64, len(n.Triggers))
	}
	return &runState{
		engine:          e,
		channels:        channels,
		channelVersions: versions,
		versionsSeen:    seen,
	}
}

func (s *runState) restore(cp checkpoint.Checkpoint) error {
	for _, name := range s.engine.channelOrder {
		val := cp.ChannelValues[name]
		if err := s.channels[name].Restore(val); err != nil {
			return fmt.Errorf("channel %q: %w", name, err)
		}
		s.channelVersions[name] = cp.ChannelVersions[name]
	}
	for _, n := range s.engine.nodes {
		if prev, ok := cp.VersionsSeen[n.Name]; ok {
			s.versionsSeen[n.Name] = maps.Clone(prev)
		} else {
			s.versionsSeen[n.Name] = make(map[string]uint64, len(n.Triggers))
		}
	}
	return nil
}

func (s *runState) buildCheckpoint(
	threadID, parentID string,
	step int,
	pendingSends []Send,
	meta map[string]any,
) checkpoint.Checkpoint {
	chVals := make(map[string]any, len(s.channels))
	for _, name := range s.engine.channelOrder {
		if v, ok := s.channels[name].Checkpoint(); ok {
			chVals[name] = v
		}
	}
	versions := maps.Clone(s.channelVersions)
	seen := make(map[string]map[string]uint64, len(s.versionsSeen))
	for nodeName, m := range s.versionsSeen {
		seen[nodeName] = maps.Clone(m)
	}
	return checkpoint.Checkpoint{
		ID:              newCheckpointID(),
		ParentID:        parentID,
		ThreadID:        threadID,
		Step:            step,
		Timestamp:       time.Now().UTC(),
		ChannelValues:   chVals,
		ChannelVersions: versions,
		VersionsSeen:    seen,
		PendingSends:    toPendingSends(pendingSends),
		Metadata:        meta,
	}
}

// applyWrites 用于外部输入注入（Step 0 或 UpdateState）：只更新本次写入涉及的通道，不清空其他未触碰的阅后即焚通道。
func (s *runState) applyWrites(writes []Write) error {
	grouped, err := s.groupWrites(writes)
	if err != nil {
		return err
	}
	for _, name := range s.engine.channelOrder {
		vals := grouped[name]
		if len(vals) == 0 {
			continue
		}
		changed, err := s.channels[name].Update(vals)
		if err != nil {
			return fmt.Errorf("channel %q: %w", name, err)
		}
		if changed {
			s.channelVersions[name]++
		}
	}
	return nil
}

// applyStepWrites 用于超步屏障统一落盘：每个通道都会被调用一次 Update（没收到写入的传 nil），
// 从而让 EphemeralValue / Topic / Barrier 等通道完成自己的超步边界清空或重置逻辑。
func (s *runState) applyStepWrites(writes []Write) ([]string, error) {
	grouped, err := s.groupWrites(writes)
	if err != nil {
		return nil, err
	}
	var updated []string
	for _, name := range s.engine.channelOrder {
		vals := grouped[name]
		changed, err := s.channels[name].Update(vals)
		if err != nil {
			return nil, fmt.Errorf("channel %q: %w", name, err)
		}
		if changed {
			s.channelVersions[name]++
			updated = append(updated, name)
		}
	}
	return updated, nil
}

func (s *runState) groupWrites(writes []Write) (map[string][]any, error) {
	grouped := make(map[string][]any)
	for _, w := range writes {
		if _, ok := s.channels[w.Channel]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownChannel, w.Channel)
		}
		grouped[w.Channel] = append(grouped[w.Channel], w.Value)
	}
	return grouped, nil
}

func (s *runState) markSeen(n Node) {
	seen := s.versionsSeen[n.Name]
	for _, ch := range n.Triggers {
		seen[ch] = s.channelVersions[ch]
	}
}

func (s *runState) snapshotAll() map[string]any {
	snap := make(map[string]any, len(s.channels))
	for _, name := range s.engine.channelOrder {
		if v, ok := s.channels[name].Get(); ok {
			snap[name] = v
		}
	}
	return snap
}

func (s *runState) snapshotFor(n Node) map[string]any {
	if len(n.Reads) == 0 {
		return s.snapshotAll()
	}
	snap := make(map[string]any, len(n.Reads))
	for _, name := range n.Reads {
		if v, ok := s.channels[name].Get(); ok {
			snap[name] = v
		}
	}
	return snap
}

type task struct {
	id          string
	node        Node
	isSend      bool
	sendPayload any
}

type taskInterrupt struct {
	taskID string
	node   string
	value  any
}

// plan 计算下一超步应当执行的所有任务（按完全确定的顺序）：
// 1. 先按顺序纳入上一超步产出的动态 Send 任务；
// 2. 再按节点注册顺序扫描，找出订阅的 Triggers 中至少有一个通道版本号大于该节点上次已见版本的节点。
func (e *Engine) plan(state *runState, step int, sends []Send) ([]task, error) {
	var tasks []task

	for i, s := range sends {
		idx, ok := e.nodeByName[s.Node]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownNode, s.Node)
		}
		tasks = append(tasks, task{
			id:          fmt.Sprintf("step:%d:send:%d:%s", step, i, s.Node),
			node:        e.nodes[idx],
			isSend:      true,
			sendPayload: s.Input,
		})
	}

	for _, n := range e.nodes {
		if len(n.Triggers) == 0 {
			continue
		}
		seen := state.versionsSeen[n.Name]
		triggered := false
		for _, ch := range n.Triggers {
			if state.channelVersions[ch] > seen[ch] {
				triggered = true
				break
			}
		}
		if triggered {
			tasks = append(tasks, task{
				id:   fmt.Sprintf("step:%d:node:%s", step, n.Name),
				node: n,
			})
		}
	}

	return tasks, nil
}

// invokeNode 执行单个节点，依次套用中间件链、单次超时限制以及重试策略。
func invokeNode(ctx context.Context, node Node, in Input, cfg RunConfig) (Result, error) {
	fn := node.Run
	// 按洋葱模型包裹中间件：cfg.Middlewares[0] 在最外层，最先进入、最后退出。
	for i := len(cfg.Middlewares) - 1; i >= 0; i-- {
		fn = cfg.Middlewares[i](node.Name, fn)
	}

	policy := cfg.DefaultRetry
	if node.Retry != nil {
		policy = node.Retry
	}
	var rp RetryPolicy
	if policy != nil {
		rp = policy.normalized()
	} else {
		rp = RetryPolicy{MaxAttempts: 1}
	}

	var lastErr error
	for attempt := 1; attempt <= rp.MaxAttempts; attempt++ {
		attemptCtx := ctx
		var cancel context.CancelFunc
		if node.Timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, node.Timeout)
		}

		res, err := fn(attemptCtx, in)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return res, nil
		}

		// 动态中断信号必须原样透传给引擎，绝不触发重试。
		var sig *dynamicInterruptSignal
		if errors.As(err, &sig) {
			return Result{}, err
		}
		// 若外层 ctx 已取消或超时，无需再重试。
		if ctx.Err() != nil {
			return Result{}, err
		}

		lastErr = err
		if attempt == rp.MaxAttempts {
			break
		}
		if rp.RetryOn != nil && !rp.RetryOn(err) {
			break
		}

		if sleepErr := sleepWithContext(ctx, rp.delay(attempt)); sleepErr != nil {
			return Result{}, sleepErr
		}
	}
	return Result{}, lastErr
}

func executeTasks(
	ctx context.Context,
	tasks []task,
	inputs []Input,
	resumeValues [][]any,
	cfg RunConfig,
	onTaskDone func(tk task, res Result) error,
) ([]Result, []taskInterrupt, error) {
	// 单任务快速路径：只有一个节点时（例如串行图）直接在当前 goroutine 执行，零调度开销。
	if len(tasks) == 1 {
		taskCtx := withResumeValues(ctx, resumeValues[0])
		res, err := invokeNode(taskCtx, tasks[0].node, inputs[0], cfg)
		if err != nil {
			var sig *dynamicInterruptSignal
			if errors.As(err, &sig) {
				return nil, []taskInterrupt{{
					taskID: tasks[0].id,
					node:   tasks[0].node.Name,
					value:  sig.value,
				}}, nil
			}
			return nil, nil, fmt.Errorf("node %q: %w", tasks[0].node.Name, err)
		}
		if onTaskDone != nil {
			if err := onTaskDone(tasks[0], res); err != nil {
				return nil, nil, fmt.Errorf("persist writes for node %q: %w", tasks[0].node.Name, err)
			}
		}
		return []Result{res}, nil, nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([]Result, len(tasks))
	errs := make([]error, len(tasks))
	canceledBySibling := make([]bool, len(tasks))
	interrupts := make([]*taskInterrupt, len(tasks))

	var sem chan struct{}
	if cfg.MaxConcurrency > 0 && cfg.MaxConcurrency < len(tasks) {
		sem = make(chan struct{}, cfg.MaxConcurrency)
	}

	var wg sync.WaitGroup
	for i, t := range tasks {
		wg.Add(1)
		go func(idx int, tk task, in Input, rv []any) {
			defer wg.Done()
			if sem != nil {
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-runCtx.Done():
					errs[idx] = runCtx.Err()
					canceledBySibling[idx] = ctx.Err() == nil
					return
				}
			}
			taskCtx := withResumeValues(runCtx, rv)
			res, err := invokeNode(taskCtx, tk.node, in, cfg)
			if err != nil {
				var sig *dynamicInterruptSignal
				if errors.As(err, &sig) {
					// 命中动态中断时不取消兄弟任务，让已经启动的兄弟跑完并把产出记入 PendingWrites。
					interrupts[idx] = &taskInterrupt{
						taskID: tk.id,
						node:   tk.node.Name,
						value:  sig.value,
					}
					return
				}
				errs[idx] = fmt.Errorf("node %q: %w", tk.node.Name, err)
				canceledBySibling[idx] = errors.Is(err, context.Canceled) && ctx.Err() == nil
				cancel()
				return
			}
			if onTaskDone != nil {
				if err := onTaskDone(tk, res); err != nil {
					errs[idx] = fmt.Errorf("persist writes for node %q: %w", tk.node.Name, err)
					cancel()
					return
				}
			}
			results[idx] = res
		}(i, t, inputs[i], resumeValues[i])
	}
	wg.Wait()

	// 真实错误优先于兄弟任务连带触发的 context.Canceled 和中断信号返回。
	var fallbackErr error
	for i, err := range errs {
		if err == nil {
			continue
		}
		if !canceledBySibling[i] {
			return nil, nil, err
		}
		if fallbackErr == nil {
			fallbackErr = err
		}
	}
	if fallbackErr != nil {
		return nil, nil, fallbackErr
	}

	var collectedInterrupts []taskInterrupt
	for _, in := range interrupts {
		if in != nil {
			collectedInterrupts = append(collectedInterrupts, *in)
		}
	}
	if len(collectedInterrupts) > 0 {
		return nil, collectedInterrupts, nil
	}
	return results, nil, nil
}

func matchInterruptNodes(tasks []task, patterns []string, when string, resumable bool) []InterruptInfo {
	matchAll := slices.Contains(patterns, "*")
	var out []InterruptInfo
	for _, t := range tasks {
		if matchAll || slices.Contains(patterns, t.node.Name) {
			out = append(out, InterruptInfo{
				Node:      t.node.Name,
				Resumable: resumable,
				When:      when,
			})
		}
	}
	return out
}

func toPendingSends(sends []Send) []checkpoint.PendingSend {
	if len(sends) == 0 {
		return nil
	}
	out := make([]checkpoint.PendingSend, len(sends))
	for i, s := range sends {
		out[i] = checkpoint.PendingSend{Node: s.Node, Input: s.Input}
	}
	return out
}

func fromPendingSends(sends []checkpoint.PendingSend) []Send {
	if len(sends) == 0 {
		return nil
	}
	out := make([]Send, len(sends))
	for i, s := range sends {
		out[i] = Send{Node: s.Node, Input: s.Input}
	}
	return out
}

func encodePendingWrites(taskID string, res Result) []checkpoint.PendingWrite {
	if len(res.Writes) == 0 && len(res.Sends) == 0 {
		return []checkpoint.PendingWrite{{TaskID: taskID, Noop: true}}
	}
	out := make([]checkpoint.PendingWrite, 0, len(res.Writes)+len(res.Sends))
	for _, w := range res.Writes {
		out = append(out, checkpoint.PendingWrite{
			TaskID:  taskID,
			Channel: w.Channel,
			Value:   w.Value,
		})
	}
	for _, s := range res.Sends {
		ps := checkpoint.PendingSend{Node: s.Node, Input: s.Input}
		out = append(out, checkpoint.PendingWrite{
			TaskID: taskID,
			Send:   &ps,
		})
	}
	return out
}

func indexPendingWrites(writes []checkpoint.PendingWrite) (map[string]Result, map[string][]any) {
	if len(writes) == 0 {
		return nil, nil
	}
	byTask := make(map[string]Result)
	resumes := make(map[string][]any)
	for _, w := range writes {
		if w.Resume {
			resumes[w.TaskID] = append(resumes[w.TaskID], w.Value)
			continue
		}
		res := byTask[w.TaskID]
		if w.Noop {
			byTask[w.TaskID] = res
			continue
		}
		if w.Send != nil {
			res.Sends = append(res.Sends, Send{Node: w.Send.Node, Input: w.Send.Input})
		} else {
			res.Writes = append(res.Writes, Write{Channel: w.Channel, Value: w.Value})
		}
		byTask[w.TaskID] = res
	}
	return byTask, resumes
}

func mergeMeta(userMeta map[string]any, source string) map[string]any {
	out := make(map[string]any, len(userMeta)+1)
	maps.Copy(out, userMeta)
	out["source"] = source
	return out
}
