package superstep_test

import (
	"context"

	"github.com/superstep-dev/superstep"
)

// drainStream 是单测专用的小辅助函数：遍历唯一的 Engine.Stream 并取出最后一个 EventStepEnd 的状态快照。
func drainStream(
	ctx context.Context,
	eng *superstep.Engine,
	initial []superstep.Write,
	opts ...superstep.Option,
) (map[string]any, error) {
	var final map[string]any
	for ev, err := range eng.Stream(ctx, initial, opts...) {
		if err != nil {
			return nil, err
		}
		if ev.Kind == superstep.EventStepEnd {
			final = ev.Values
		}
	}
	return final, nil
}
