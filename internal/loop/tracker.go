package loop

import "sync"

// Offset 是一个分区待提交的位移：Next 是下一条待消费的位置（最后一条已处理消息的位移 + 1），
// Epoch 是那条消息的 leader epoch（引擎不支持时为 -1）。
type Offset struct {
	Next  int64
	Epoch int32
}

// Offsets 是按 topic → partition 组织的待提交位移。
type Offsets map[string]map[int32]Offset

// cloneOffsets 返回 offsets 的浅拷贝（分区 map 一并拷贝）。
func cloneOffsets(offsets Offsets) Offsets {
	if len(offsets) == 0 {
		return nil
	}
	out := make(Offsets, len(offsets))
	for topic, partitions := range offsets {
		out[topic] = make(map[int32]Offset, len(partitions))
		for partition, offset := range partitions {
			out[topic][partition] = offset
		}
	}
	return out
}

// mergeOffsets 把 src 并入 dst：同一分区保留较大的 Next。
func mergeOffsets(dst, src Offsets) Offsets {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		return cloneOffsets(src)
	}
	for topic, partitions := range src {
		target := dst[topic]
		if target == nil {
			target = make(map[int32]Offset, len(partitions))
			dst[topic] = target
		}
		for partition, offset := range partitions {
			if cur, ok := target[partition]; !ok || offset.Next > cur.Next {
				target[partition] = offset
			}
		}
	}
	return dst
}

// Entry 是一条已交给 worker、等待处理完成的记录在 Tracker 中的占位。
type Entry struct {
	key    partKey
	offset int64
	epoch  int32
	done   bool
}

type partKey struct {
	topic     string
	partition int32
}

// Tracker 按分区记录已派发记录的完成情况，并计算"连续已处理前缀"对应的待提交位移。
//
// Kafka 每个分区只有一个已提交位置：提交位移 N 意味着 N 之前的消息全部视为已消费。
// 并发处理时记录可能乱序完成，因此只有从头连续完成的那一段才能提交——否则在
// "处理了 offset 5 却还没处理 offset 3 时提交 5"会丢失 offset 3。
type Tracker struct {
	mu      sync.Mutex
	queues  map[partKey][]*Entry // 每个分区一个 FIFO，元素按派发顺序排列
	pending Offsets              // 连续前缀已推进、但尚未被提交循环取走的位移
}

// NewTracker 创建 Tracker。
func NewTracker() *Tracker {
	return &Tracker{queues: map[partKey][]*Entry{}}
}

// Dispatch 登记一条新派发的记录，返回它的占位。同一分区的记录必须按拉取顺序调用。
func (t *Tracker) Dispatch(topic string, partition int32, offset int64, epoch int32) *Entry {
	e := &Entry{key: partKey{topic, partition}, offset: offset, epoch: epoch}
	t.mu.Lock()
	t.queues[e.key] = append(t.queues[e.key], e)
	t.mu.Unlock()
	return e
}

// Done 标记记录处理完成，并推进所在分区的连续前缀。返回是否有新的位移可提交。
func (t *Tracker) Done(e *Entry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	e.done = true

	queue := t.queues[e.key]
	drained := 0
	for drained < len(queue) && queue[drained].done {
		drained++
	}
	if drained == 0 {
		return false
	}
	// 队首到第一个未完成记录之间的部分都已处理，可以提交。
	last := queue[drained-1]
	if t.pending == nil {
		t.pending = Offsets{}
	}
	partitions := t.pending[e.key.topic]
	if partitions == nil {
		partitions = map[int32]Offset{}
		t.pending[e.key.topic] = partitions
	}
	partitions[e.key.partition] = Offset{Next: last.offset + 1, Epoch: last.epoch}

	remaining := queue[drained:]
	clear(queue[:drained]) // 释放对已完成记录的引用
	if len(remaining) == 0 {
		delete(t.queues, e.key)
	} else {
		t.queues[e.key] = remaining
	}
	return true
}

// TakePending 取走并清空当前可提交的位移。
func (t *Tracker) TakePending() Offsets {
	t.mu.Lock()
	defer t.mu.Unlock()
	pending := t.pending
	t.pending = nil
	return pending
}
