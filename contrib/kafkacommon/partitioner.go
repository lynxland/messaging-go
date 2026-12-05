package kafkacommon

import "hash/fnv"

// Partitioner 决定一条消息落在目的地的哪个分区。
//
// 两个 Kafka 驱动的 ProducerConfig.Partitioner 接收它。内置算法是 Murmur2（默认）与 FNV1a；
// 自定义算法可以用 FuncPartitioner 包装一个函数，也可以自己实现本接口。
//
// 实现必须并发安全：驱动可能在多个 goroutine 里同时调用 Partition。
type Partitioner interface {
	// Partition 返回分区下标，取值范围 [0, n)，n 是可用分区数；key 是消息的路由键。
	Partition(key []byte, n int) int
}

// 内置分区算法。
var (
	// Murmur2 是默认算法：对 Key 做 Murmur2 哈希，与 Java 客户端的默认分区器一致，
	// 相同的 Key 始终落在同一分区。
	Murmur2 Partitioner = murmur2Partitioner{}
	// FNV1a 对 Key 做 FNV-1a 哈希，与 sarama 的 HashPartitioner 一致。
	FNV1a Partitioner = fnv1aPartitioner{}
)

// FuncPartitioner 把函数适配为 Partitioner。
type FuncPartitioner func(key []byte, n int) int

// Partition 调用被包装的函数。
func (f FuncPartitioner) Partition(key []byte, n int) int { return f(key, n) }

// IsBuiltin 判断 p 是否为内置算法（Murmur2 或 FNV1a）。
//
// 驱动据此区分无 Key 消息的处理方式：内置算法只用于有 Key 的消息，无 Key 的消息保持驱动原有的
// 分发方式；自定义实现对每条消息都会被调用。
func IsBuiltin(p Partitioner) bool {
	switch p.(type) {
	case murmur2Partitioner, fnv1aPartitioner:
		return true
	default:
		return false
	}
}

// NormalizePartition 把分区器的返回值归一到 [0, n)：越界的下标按取模处理，而不是让生产端 panic。
// n 不大于 0 时返回 0。
func NormalizePartition(index, n int) int {
	if n <= 0 {
		return 0
	}
	return (index%n + n) % n
}

type murmur2Partitioner struct{}

// Partition 实现 Partitioner：与 Java 客户端一样，先把哈希值的符号位清零再取模。
func (murmur2Partitioner) Partition(key []byte, n int) int {
	if n <= 0 {
		return 0
	}
	return int(murmur2(key)&0x7fffffff) % n
}

type fnv1aPartitioner struct{}

// Partition 实现 Partitioner：与 sarama 一样，对带符号的余数取绝对值。
func (fnv1aPartitioner) Partition(key []byte, n int) int {
	if n <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(key)
	p := int32(h.Sum32()) % int32(n)
	if p < 0 {
		p = -p
	}
	return int(p)
}

// murmur2 是 Kafka 的 murmur2 哈希，移植自 Java 客户端的 Utils.murmur2。
func murmur2(data []byte) uint32 {
	length := len(data)
	const (
		seed uint32 = 0x9747b28c
		m           = 0x5bd1e995
		r           = 24
	)

	h := seed ^ uint32(length)
	length4 := length / 4

	for i := 0; i < length4; i++ {
		i4 := i * 4
		k := (uint32(data[i4+0]) & 0xff) + ((uint32(data[i4+1]) & 0xff) << 8) +
			((uint32(data[i4+2]) & 0xff) << 16) + ((uint32(data[i4+3]) & 0xff) << 24)
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}

	extra := length % 4
	if extra >= 3 {
		h ^= (uint32(data[(length & ^3)+2]) & 0xff) << 16
	}
	if extra >= 2 {
		h ^= (uint32(data[(length & ^3)+1]) & 0xff) << 8
	}
	if extra >= 1 {
		h ^= uint32(data[length & ^3]) & 0xff
		h *= m
	}

	h ^= h >> 13
	h *= m
	h ^= h >> 15

	return h
}
