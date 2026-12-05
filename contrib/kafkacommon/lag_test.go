package kafkacommon

import (
	"slices"
	"testing"
)

func TestComputeLag(t *testing.T) {
	for _, tc := range []struct {
		name      string
		high      map[int32]int64
		committed map[int32]int64
		want      []PartitionLag
	}{
		{
			name:      "no partitions",
			high:      nil,
			committed: nil,
			want:      []PartitionLag{},
		},
		{
			name: "mixed",
			high: map[int32]int64{0: 10, 1: 7, 2: 3},
			// 分区 1 从未提交（缺失），分区 2 的 broker 返回值是 -1：两者都视为从未提交。
			committed: map[int32]int64{0: 4, 1: NoCommittedOffset, 2: -1},
			want: []PartitionLag{
				{Partition: 0, High: 10, Committed: 4, Lag: 6},
				{Partition: 1, High: 7, Committed: NoCommittedOffset, Lag: NoCommittedOffset},
				{Partition: 2, High: 3, Committed: NoCommittedOffset, Lag: NoCommittedOffset},
			},
		},
		{
			name: "caught up and empty partition",
			high: map[int32]int64{0: 42, 1: 0},
			// 分区 1 是空分区：高水位为 0，消费组提交过 0，滞后为 0（而不是"从未提交"）。
			committed: map[int32]int64{0: 42, 1: 0},
			want: []PartitionLag{
				{Partition: 0, High: 42, Committed: 42, Lag: 0},
				{Partition: 1, High: 0, Committed: 0, Lag: 0},
			},
		},
		{
			name:      "committed beyond high watermark",
			high:      map[int32]int64{0: 5},
			committed: map[int32]int64{0: 9},
			want:      []PartitionLag{{Partition: 0, High: 5, Committed: 9, Lag: 0}},
		},
		{
			name:      "stale committed partitions are ignored",
			high:      map[int32]int64{0: 5},
			committed: map[int32]int64{0: 1, 7: 3},
			want:      []PartitionLag{{Partition: 0, High: 5, Committed: 1, Lag: 4}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputeLag(tc.high, tc.committed)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ComputeLag = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// 结果必须按分区号升序，与 map 的遍历顺序无关。
func TestComputeLagSorted(t *testing.T) {
	high := make(map[int32]int64)
	for p := int32(0); p < 50; p++ {
		high[p] = int64(p)
	}
	got := ComputeLag(high, nil)
	if len(got) != 50 {
		t.Fatalf("len = %d, want 50", len(got))
	}
	for i, lag := range got {
		if lag.Partition != int32(i) {
			t.Fatalf("got[%d].Partition = %d, want %d", i, lag.Partition, i)
		}
	}
}
