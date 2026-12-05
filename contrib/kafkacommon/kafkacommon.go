// Package kafkacommon 存放两个 Kafka 驱动包（kafkago / franz）共用的类型与算法：配置枚举、消息元数据、
// 分区器与消费滞后量。
//
// 两个驱动包通过类型别名重新导出这里的定义，保证它们的语义完全一致，
// 业务代码在两个驱动之间切换时无需修改，通常也不需要直接引入本模块。
package kafkacommon

import (
	"time"

	"github.com/lynxland/messaging-go"
)

// Acks 是生产端等待确认的级别。零值表示未设置（继承全局或默认 RequireAll）。
type Acks int

const (
	// RequireAll 等待全部 ISR 副本确认（默认，等价于 Kafka 的 acks=-1）。
	RequireAll Acks = iota + 1
	// RequireOne 仅等待 leader 副本确认（acks=1）。
	RequireOne
	// RequireNone 不等待确认（acks=0）。
	RequireNone
)

// Compression 是消息压缩算法。零值表示未设置（继承全局或默认 NoCompression）。
type Compression int

const (
	// NoCompression 不压缩（默认）。
	NoCompression Compression = iota + 1
	// Gzip 使用 gzip。
	Gzip
	// Snappy 使用 snappy。
	Snappy
	// Lz4 使用 lz4。
	Lz4
	// Zstd 使用 zstd。
	Zstd
)

// StartOffset 决定消费组没有已提交位移时从哪里开始消费。零值表示未设置（继承全局或默认 StartAtLatest）。
type StartOffset int

const (
	// StartAtLatest 从最新位置开始（默认，等价于 Java 客户端的 auto.offset.reset=latest）。
	StartAtLatest StartOffset = iota + 1
	// StartAtEarliest 从最早位置开始（earliest）。
	StartAtEarliest
)

// CommitImmediate 在 topic 级覆盖配置中用于显式覆写回"推进即提交"（CommitInterval = 0）。
const CommitImmediate time.Duration = -1

// SCRAMAlgorithm 是 SCRAM 认证使用的哈希算法。
type SCRAMAlgorithm int

const (
	// SCRAMSHA256 使用 SCRAM-SHA-256。
	SCRAMSHA256 SCRAMAlgorithm = iota
	// SCRAMSHA512 使用 SCRAM-SHA-512。
	SCRAMSHA512
)

// 消费端填充在 messaging.Message.Metadata 中的键。
const (
	// MetaTopic 真实物理 topic 名（string）。当逻辑名与物理名分离时，msg.Destination 为逻辑名，
	// 真实物理 topic 名通过 MetaTopic 读取。
	MetaTopic = "kafka.topic"
	// MetaPartition 分区号（int32）。
	MetaPartition = "kafka.partition"
	// MetaOffset 消息位移（int64）。
	MetaOffset = "kafka.offset"
	// MetaTimestamp 消息写入 Kafka 的时间（time.Time）。
	MetaTimestamp = "kafka.timestamp"
)

// Topic 返回消息实际来自的物理 Kafka topic 名。
func Topic(msg *messaging.Message) (string, bool) {
	return meta[string](msg, MetaTopic)
}

// Partition 返回消息所在的分区号。
func Partition(msg *messaging.Message) (int32, bool) {
	return meta[int32](msg, MetaPartition)
}

// Offset 返回消息的位移。
func Offset(msg *messaging.Message) (int64, bool) {
	return meta[int64](msg, MetaOffset)
}

// Timestamp 返回消息写入 Kafka 的时间。
func Timestamp(msg *messaging.Message) (time.Time, bool) {
	return meta[time.Time](msg, MetaTimestamp)
}

func meta[T any](msg *messaging.Message, key string) (T, bool) {
	if msg == nil || msg.Metadata == nil {
		var zero T
		return zero, false
	}
	v, ok := msg.Metadata[key].(T)
	return v, ok
}
