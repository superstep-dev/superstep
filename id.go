package superstep

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

var idSeq atomic.Uint64

// newCheckpointID 仅用 Go 标准库生成按时间有序、抗碰撞的全局唯一 Checkpoint ID。
// 结构（16 字节 / 32 位十六进制字符串）：
//   - 前 8 字节：当前 Unix 毫秒时间戳（大端序，保证字典序近似时间序）；
//   - 中 4 字节：进程内原子递增序号（保证同一毫秒内多次生成严格有序且不冲突）；
//   - 后 4 字节：crypto/rand 随机数（降低多实例并发碰撞概率）。
func newCheckpointID() string {
	var buf [16]byte
	ms := uint64(time.Now().UnixMilli())
	binary.BigEndian.PutUint64(buf[0:8], ms)
	seq := idSeq.Add(1)
	binary.BigEndian.PutUint32(buf[8:12], uint32(seq))
	if _, err := rand.Read(buf[12:16]); err != nil {
		// 极端情况下若系统随机源不可用，退化为“时间戳 + 递增序号”，仍保证进程内唯一。
		return fmt.Sprintf("%016x%08x", ms, seq)
	}
	return hex.EncodeToString(buf[:])
}
