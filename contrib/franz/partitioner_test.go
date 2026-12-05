package franz

import (
	"hash/fnv"
	"math/rand/v2"
	"testing"

	kgo "github.com/twmb/franz-go/pkg/kgo"

	kafkacommon "github.com/lynxland/messaging-go/contrib/kafkacommon"
)

func fnv32a(b []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(b)
	return h.Sum32()
}

// randomKeys 生成一批长度、内容各异的 Key：覆盖 1 到 3 字节的尾部分支与多字节的主体循环。
func randomKeys(r *rand.Rand, count int) [][]byte {
	keys := make([][]byte, count)
	for i := range keys {
		keys[i] = make([]byte, r.IntN(40))
		for j := range keys[i] {
			keys[i][j] = byte(r.IntN(256))
		}
	}
	return keys
}

// 内置分区算法必须与 franz-go 自带实现逐 Key 一致：显式配置 Murmur2 / FNV1a 时驱动走的是
// kafkacommon 的实现，而未配置时走的是 franz-go 的实现，两者不能有任何偏差。
// 这也是两个驱动行为一致的前提（kafkago 对同一个实现做相同断言）。
func TestPartitionerMatchesNative(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	keys := randomKeys(r, 3000)
	murmurNative := kgo.StickyKeyPartitioner(nil).ForTopic("t")
	fnvNative := kgo.StickyKeyPartitioner(kgo.SaramaCompatHasher(fnv32a)).ForTopic("t")
	murmurOurs := resolvedProducer{partitioner: Murmur2}.kafkaPartitioner().ForTopic("t")
	fnvOurs := resolvedProducer{partitioner: FNV1a}.kafkaPartitioner().ForTopic("t")

	for _, n := range []int{1, 2, 3, 5, 17, 64, 100} {
		for _, key := range keys {
			rec := &kgo.Record{Key: key}
			want, got := murmurNative.Partition(rec, n), murmurOurs.Partition(rec, n)
			if got != want {
				t.Fatalf("Murmur2.Partition(% x, %d) = %d, franz-go 给出 %d", key, n, got, want)
			}
			want, got = fnvNative.Partition(rec, n), fnvOurs.Partition(rec, n)
			if got != want {
				t.Fatalf("FNV1a.Partition(% x, %d) = %d, franz-go 给出 %d", key, n, got, want)
			}
		}
	}
}

// 未设置分区器时必须原样使用 franz-go 自带的分区器，不经过任何包装。
func TestPartitionerDefaultIsNative(t *testing.T) {
	p := resolvedProducer{}.kafkaPartitioner()
	if _, ours := p.(*partitionerAdapter); ours {
		t.Fatalf("未设置分区器时不应经过 partitionerAdapter 包装")
	}
}

// 无 Key 的消息不交给内置算法，仍然由 franz-go 粘性随机分发；自定义实现对每条消息都会被调用。
func TestPartitionerKeyless(t *testing.T) {
	calls := 0
	custom := FuncPartitioner(func(key []byte, n int) int {
		calls++
		if len(key) == 0 {
			return 3
		}
		return 2
	})
	for _, tc := range []struct {
		name string
		p    Partitioner
		want func(got int) bool
	}{
		{"murmur2", Murmur2, func(got int) bool { return got >= 0 && got < 5 }},
		{"fnv1a", FNV1a, func(got int) bool { return got >= 0 && got < 5 }},
		{"custom", custom, func(got int) bool { return got == 3 }},
	} {
		got := resolvedProducer{partitioner: tc.p}.kafkaPartitioner().ForTopic("t").Partition(&kgo.Record{}, 5)
		if !tc.want(got) {
			t.Errorf("%s: 无 Key 消息落在分区 %d", tc.name, got)
		}
	}
	if calls != 1 {
		t.Errorf("内置算法不应处理无 Key 消息，自定义分区器被调用了 %d 次，应为 1 次", calls)
	}
}

func TestPartitionerCustom(t *testing.T) {
	for _, tc := range []struct {
		name string
		ret  int
		want int
	}{
		{"in range", 2, 2},
		{"overflow", 7, 2},
		{"negative", -1, 4},
	} {
		p := resolvedProducer{partitioner: FuncPartitioner(func([]byte, int) int { return tc.ret })}.kafkaPartitioner().ForTopic("t")
		if got := p.Partition(&kgo.Record{Key: []byte("k")}, 5); got != tc.want {
			t.Errorf("%s: 自定义分区器返回 %d，5 个分区时落在 %d，应为 %d", tc.name, tc.ret, got, tc.want)
		}
	}
	// 分区数为 0 时不能 panic。
	p := resolvedProducer{partitioner: Murmur2}.kafkaPartitioner().ForTopic("t")
	if got := p.Partition(&kgo.Record{Key: []byte("k")}, 0); got != 0 {
		t.Errorf("分区数为 0 时 Partition = %d，应为 0", got)
	}
}

// RequiresConsistency 决定 franz-go 在"全部分区"还是"可写分区"里选：有 Key 的消息、以及交给自定义
// 实现的消息必须在全部分区里选，落点才是确定的。
func TestPartitionerRequiresConsistency(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    Partitioner
		key  []byte
		want bool
	}{
		{"murmur2 keyed", Murmur2, []byte("k"), true},
		{"murmur2 keyless", Murmur2, nil, false},
		{"fnv1a keyed", FNV1a, []byte("k"), true},
		{"fnv1a keyless", FNV1a, nil, false},
		{"custom keyed", FuncPartitioner(func([]byte, int) int { return 0 }), []byte("k"), true},
		{"custom keyless", FuncPartitioner(func([]byte, int) int { return 0 }), nil, true},
	} {
		p := resolvedProducer{partitioner: tc.p}.kafkaPartitioner().ForTopic("t")
		if got := p.RequiresConsistency(&kgo.Record{Key: tc.key}); got != tc.want {
			t.Errorf("%s: RequiresConsistency = %v，应为 %v", tc.name, got, tc.want)
		}
	}
}

// 全局分区器是对未覆写 topic 的兜底，topic 级设置优先。
func TestPartitionerMerge(t *testing.T) {
	global := FNV1a
	topic := Murmur2
	base, err := resolveProducerDefault(ProducerConfig{Partitioner: global})
	if err != nil {
		t.Fatalf("resolveProducerDefault: %v", err)
	}
	if base.partitioner != global {
		t.Fatalf("全局分区器 = %v，应为 FNV1a", base.partitioner)
	}
	merged, err := mergeProducer(base, ProducerConfig{})
	if err != nil {
		t.Fatalf("mergeProducer: %v", err)
	}
	if merged.partitioner != global {
		t.Fatalf("未覆写的 topic 沿用 %v，应为全局的 FNV1a", merged.partitioner)
	}
	merged, err = mergeProducer(base, ProducerConfig{Partitioner: topic})
	if err != nil {
		t.Fatalf("mergeProducer: %v", err)
	}
	if merged.partitioner != topic {
		t.Fatalf("topic 级覆写后为 %v，应为 Murmur2", merged.partitioner)
	}
}

// 内置分区器可比较：同连接、同参数的 topic 仍然共享底层 Client。函数形式的分区器不可比较，
// 每个 topic 独占 Client（设置 Conn 时的全局兜底 Client 也各算一个）。
func TestPartitionerClientSharing(t *testing.T) {
	conn := ConnConfig{Brokers: []string{"127.0.0.1:9092"}}

	shared, err := NewSender(SenderConfig{
		Conn:    conn,
		Default: ProducerConfig{Partitioner: FNV1a},
		Topics:  map[string]ProducerConfig{"a": {}, "b": {}},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer shared.Close()
	if len(shared.clients) != 1 {
		t.Errorf("两个 topic 使用内置分区器时创建了 %d 个 Client，应共享 1 个", len(shared.clients))
	}

	fn := FuncPartitioner(func(key []byte, n int) int { return kafkacommon.FNV1a.Partition(key, n) })
	own, err := NewSender(SenderConfig{
		Conn:    conn,
		Default: ProducerConfig{Partitioner: fn},
		Topics:  map[string]ProducerConfig{"a": {}, "b": {}},
	})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	defer own.Close()
	if len(own.clients) != 3 {
		t.Errorf("两个 topic 使用函数分区器时创建了 %d 个 Client，连同全局兜底应各占 1 个、共 3 个", len(own.clients))
	}
}
