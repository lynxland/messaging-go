package kafkacommon

import (
	"encoding/hex"
	"sync"
	"testing"
)

// partitionVectors 的期望值取自 kafka-go v0.4.51 的 Murmur2Balancer 与 Hash：它们分别是 Java 客户端
// murmur2 与 sarama HashPartitioner 的移植，是这两个算法的参考实现。两个驱动包另有与各自底层库
// 原生实现逐 Key 对拍的测试（kafkago_test.go / franz_test.go 的 TestPartitionerMatchesNative）。
// 每个值是 [Murmur2, FNV1a] 在该分区数下的下标。
var partitionVectors = map[string]map[int][2]int{
	"kafka":       {1: {0, 0}, 2: {0, 1}, 3: {1, 2}, 17: {14, 9}, 100: {80, 45}},
	"golang":      {1: {0, 0}, 2: {0, 1}, 3: {2, 2}, 17: {16, 4}, 100: {46, 87}},
	"murmur":      {1: {0, 0}, 2: {1, 1}, 3: {0, 2}, 17: {0, 9}, 100: {93, 93}},
	"hello world": {1: {0, 0}, 2: {1, 1}, 3: {1, 1}, 17: {13, 14}, 100: {59, 89}},
	"a":           {1: {0, 0}, 2: {0, 0}, 3: {1, 0}, 17: {0, 16}, 100: {24, 76}},
	"ab":          {1: {0, 0}, 2: {0, 0}, 3: {2, 0}, 17: {8, 15}, 100: {34, 46}},
	"abc":         {1: {0, 0}, 2: {1, 1}, 3: {0, 2}, 17: {16, 1}, 100: {7, 31}},
	"abcd":        {1: {0, 0}, 2: {0, 1}, 3: {2, 0}, 17: {7, 11}, 100: {0, 63}},
	"order-123":   {1: {0, 0}, 2: {1, 0}, 3: {1, 0}, 17: {15, 3}, 100: {53, 50}},
	"":            {1: {0, 0}, 2: {1, 1}, 3: {0, 0}, 17: {11, 0}, 100: {81, 35}},
	// 长度恰好是 4 的倍数（没有尾部字节）。
	"\x00\a\x0e\x15\x1c#*18?FMT[bipw~\x85\x8c\x93\x9a\xa1\xa8\xaf\xb6\xbd\xc4\xcb\xd2\xd9\xe0\xe7\xee\xf5\xfc\x03\n\x11\x18\x1f&-4;BIPW^elsz\x81\x88\x8f\x96\x9d\xa4\xab\xb2\xb9\xc0\xc7\xce\xd5\xdc\xe3\xea\xf1\xf8\xff\x06\r\x14\x1b\")07>ELSZahov}\x84\x8b\x92\x99\xa0\xa7\xae\xb5": {
		1: {0, 0}, 2: {0, 1}, 3: {0, 1}, 17: {2, 2}, 100: {68, 71},
	},
}

func TestBuiltinPartitioners(t *testing.T) {
	// 含非 ASCII 字节的 Key：哈希按原始字节计算，不经过任何字符集转换。
	raw, _ := hex.DecodeString("00ff105a5b5c5d")
	vectors := partitionVectors
	vectors[string(raw)] = map[int][2]int{1: {0, 0}, 2: {0, 0}, 3: {1, 0}, 17: {11, 0}, 100: {42, 36}}

	for key, byPartitions := range vectors {
		for n, want := range byPartitions {
			// 相同的 Key 反复计算必须得到相同结果，这是"同 Key 落在同一分区"的前提。
			for range 2 {
				if got := Murmur2.Partition([]byte(key), n); got != want[0] {
					t.Errorf("Murmur2.Partition(%q, %d) = %d, want %d", key, n, got, want[0])
				}
				if got := FNV1a.Partition([]byte(key), n); got != want[1] {
					t.Errorf("FNV1a.Partition(%q, %d) = %d, want %d", key, n, got, want[1])
				}
			}
		}
	}
}

// 分区数不大于 0 时不能 panic：底层客户端对空分区列表的 topic 可能走到这里。
func TestBuiltinPartitionersNoPartitions(t *testing.T) {
	for _, p := range []Partitioner{Murmur2, FNV1a} {
		if got := p.Partition([]byte("kafka"), 0); got != 0 {
			t.Errorf("%T.Partition with 0 partitions = %d, want 0", p, got)
		}
	}
}

func TestFuncPartitioner(t *testing.T) {
	p := FuncPartitioner(func(key []byte, n int) int { return len(key) % n })
	if got := p.Partition([]byte("abcd"), 3); got != 1 {
		t.Fatalf("FuncPartitioner.Partition = %d, want 1", got)
	}
}

func TestIsBuiltin(t *testing.T) {
	calls := 0
	fn := FuncPartitioner(func([]byte, int) int { calls++; return 0 })
	for _, tc := range []struct {
		name string
		p    Partitioner
		want bool
	}{
		{"nil", nil, false},
		{"murmur2", Murmur2, true},
		{"fnv1a", FNV1a, true},
		{"func", fn, false},
	} {
		if got := IsBuiltin(tc.p); got != tc.want {
			t.Errorf("IsBuiltin(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
	if calls != 0 {
		t.Errorf("IsBuiltin 调用了分区器 %d 次，不应有调用", calls)
	}
}

func TestNormalizePartition(t *testing.T) {
	for _, tc := range []struct {
		name           string
		index, n, want int
	}{
		{"in range", 3, 5, 3},
		{"overflow", 7, 5, 2},
		{"exact multiple", 10, 5, 0},
		{"negative one", -1, 5, 4},
		{"negative", -7, 5, 3},
		{"zero partitions", 5, 0, 0},
		{"negative partitions", 3, -1, 0},
	} {
		if got := NormalizePartition(tc.index, tc.n); got != tc.want {
			t.Errorf("%s: NormalizePartition(%d, %d) = %d, want %d", tc.name, tc.index, tc.n, got, tc.want)
		}
	}
}

// 驱动可能在多个 goroutine 里同时调用 Partition：内置算法必须并发安全。
func TestBuiltinPartitionersConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				if got := Murmur2.Partition([]byte("kafka"), 17); got != 14 {
					t.Errorf("Murmur2.Partition = %d, want 14 (goroutine %d, round %d)", got, i, j)
				}
				if got := FNV1a.Partition([]byte("kafka"), 17); got != 9 {
					t.Errorf("FNV1a.Partition = %d, want 9 (goroutine %d, round %d)", got, i, j)
				}
			}
		}()
	}
	wg.Wait()
}
