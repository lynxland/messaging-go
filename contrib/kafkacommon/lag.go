package kafkacommon

import (
	"cmp"
	"slices"
)

// NoCommittedOffset 表示该分区在所查询的消费组下还没有提交过位移。
const NoCommittedOffset int64 = -1

// PartitionLag 是一个分区的消费滞后量。
type PartitionLag struct {
	// Partition 是分区号。
	Partition int32
	// High 是高水位：分区里下一条将被写入的位移。
	High int64
	// Committed 是消费组已提交的位移，也就是下一条待消费的位置；从未提交过时等于 NoCommittedOffset。
	Committed int64
	// Lag 是尚未被消费组消费的消息数，等于 High - Committed；从未提交过时等于 NoCommittedOffset。
	Lag int64
}

// ComputeLag 由各分区的高水位与已提交位移计算滞后量，按分区号升序返回，high 里的每个分区一项。
// 两个 Kafka 驱动的 Receiver.Lag 都用它收尾，保证结果的形式一致。
//
// 两个 map 都以分区号为键。committed 里没有的分区、或位移为负数的分区（broker 用 -1 表示从未提交），
// 视为从未提交过：Committed 与 Lag 均为 NoCommittedOffset，调用方不应把它当成满额积压。
// 已提交位移大于高水位时（例如 topic 被删除重建）Lag 记为 0，不返回负数。
func ComputeLag(high, committed map[int32]int64) []PartitionLag {
	out := make([]PartitionLag, 0, len(high))
	for partition, h := range high {
		lag := PartitionLag{Partition: partition, High: h, Committed: NoCommittedOffset, Lag: NoCommittedOffset}
		if c, ok := committed[partition]; ok && c >= 0 {
			lag.Committed = c
			lag.Lag = max(h-c, 0)
		}
		out = append(out, lag)
	}
	slices.SortFunc(out, func(a, b PartitionLag) int { return cmp.Compare(a.Partition, b.Partition) })
	return out
}
