// Package snowflake 提供基于雪花算法的分布式ID生成器
package snowflake

import (
	"fmt"
	"sync"
	"time"
)

const (
	// Epoch 起始时间戳 (2026-01-01 00:00:00 UTC)
	Epoch int64 = 1767225600000

	// WorkerIDBits 机器ID位数
	WorkerIDBits = 10

	// SequenceBits 序列号位数
	SequenceBits = 12

	// MaxWorkerID 最大机器ID
	MaxWorkerID = -1 ^ (-1 << WorkerIDBits)

	// MaxSequence 最大序列号
	MaxSequence = -1 ^ (-1 << SequenceBits)

	// WorkerIDShift 机器ID左移位数
	WorkerIDShift = SequenceBits

	// TimestampShift 时间戳左移位数
	TimestampShift = SequenceBits + WorkerIDBits
)

// SnowflakeIDGenerator 雪花算法ID生成器
type SnowflakeIDGenerator struct {
	mu            sync.Mutex
	workerID      int64
	sequence      int64
	lastTimestamp int64
}

// NewSnowflakeIDGenerator 创建雪花算法ID生成器
func NewSnowflakeIDGenerator(workerID int64) (*SnowflakeIDGenerator, error) {
	if workerID < 0 || workerID > MaxWorkerID {
		return nil, fmt.Errorf("worker ID must be between 0 and %d", MaxWorkerID)
	}

	return &SnowflakeIDGenerator{
		workerID:      workerID,
		sequence:      0,
		lastTimestamp: -1,
	}, nil
}

// NextID 生成下一个ID
func (g *SnowflakeIDGenerator) NextID() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	timestamp := g.currentMilliseconds()

	if timestamp < g.lastTimestamp {
		return 0, fmt.Errorf("clock moved backwards, refusing to generate id")
	}

	if timestamp == g.lastTimestamp {
		// 同一毫秒内，序列号递增
		g.sequence = (g.sequence + 1) & MaxSequence
		if g.sequence == 0 {
			// 序列号溢出，等待下一毫秒
			timestamp = g.waitNextMillis(g.lastTimestamp)
		}
	} else {
		// 不同毫秒，序列号重置
		g.sequence = 0
	}

	g.lastTimestamp = timestamp

	// 组装ID
	id := ((timestamp - Epoch) << TimestampShift) |
		(g.workerID << WorkerIDShift) |
		g.sequence

	return id, nil
}

// currentMilliseconds 当前毫秒时间戳
func (g *SnowflakeIDGenerator) currentMilliseconds() int64 {
	return time.Now().UnixNano() / 1e6
}

// waitNextMillis 等待下一毫秒
func (g *SnowflakeIDGenerator) waitNextMillis(lastTimestamp int64) int64 {
	timestamp := g.currentMilliseconds()
	for timestamp <= lastTimestamp {
		timestamp = g.currentMilliseconds()
	}
	return timestamp
}

// ParseID 解析ID，返回时间戳、机器ID和序列号
func ParseID(id int64) (timestamp int64, workerID int64, sequence int64) {
	timestamp = (id >> TimestampShift) + Epoch
	workerID = (id >> WorkerIDShift) & MaxWorkerID
	sequence = id & MaxSequence
	return
}

// 全局ID生成器
var (
	globalIDGenerator *SnowflakeIDGenerator
	once              sync.Once
)

// InitIDGenerator 初始化全局ID生成器
func InitIDGenerator(workerID int64) error {
	var err error
	once.Do(func() {
		globalIDGenerator, err = NewSnowflakeIDGenerator(workerID)
	})
	return err
}

// NextID 生成下一个ID（使用全局生成器）
func NextID() (int64, error) {
	if globalIDGenerator == nil {
		return 0, fmt.Errorf("id generator not initialized, call InitIDGenerator first")
	}
	return globalIDGenerator.NextID()
}
