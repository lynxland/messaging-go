package franz

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

var errLagBoom = errors.New("lag boom")

// fakeLagClient 用预设的响应顶替 broker，并按顺序记下 lag 发出的请求。
type fakeLagClient struct {
	metadata *kmsg.MetadataResponse
	offsets  *kmsg.ListOffsetsResponse
	fetch    *kmsg.OffsetFetchResponse
	// errAt 非零时让第几个请求失败（从 1 开始计数）。
	errAt int
	trace []string
}

func (f *fakeLagClient) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	switch r := req.(type) {
	case *kmsg.MetadataRequest:
		var topics []string
		for _, t := range r.Topics {
			topics = append(topics, *t.Topic)
		}
		f.trace = append(f.trace, fmt.Sprintf("metadata %v", topics))
		return f.metadata, f.fail(1)
	case *kmsg.ListOffsetsRequest:
		var parts []string
		for _, p := range r.Topics[0].Partitions {
			parts = append(parts, fmt.Sprintf("%d@%d", p.Partition, p.Timestamp))
		}
		f.trace = append(f.trace, fmt.Sprintf("offsets %s %v", r.Topics[0].Topic, parts))
		return f.offsets, f.fail(2)
	case *kmsg.OffsetFetchRequest:
		f.trace = append(f.trace, fmt.Sprintf("fetch %s %v", r.Group, r.Topics[0].Partitions))
		return f.fetch, f.fail(3)
	}
	return nil, fmt.Errorf("unexpected request %T", req)
}

func (f *fakeLagClient) fail(nth int) error {
	if f.errAt == nth {
		return errLagBoom
	}
	return nil
}

func lagFixture() *fakeLagClient {
	name := "orders"
	return &fakeLagClient{
		metadata: &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{{
			Topic:      &name,
			Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 2}, {Partition: 0}, {Partition: 1}},
		}}},
		offsets: &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{
			Topic: name,
			Partitions: []kmsg.ListOffsetsResponseTopicPartition{
				{Partition: 0, Offset: 10},
				{Partition: 1, Offset: 7},
				{Partition: 2, Offset: 0},
			},
		}}},
		fetch: &kmsg.OffsetFetchResponse{Topics: []kmsg.OffsetFetchResponseTopic{{
			Topic: name,
			Partitions: []kmsg.OffsetFetchResponseTopicPartition{
				{Partition: 0, Offset: 4},
				{Partition: 1, Offset: -1},
				{Partition: 2, Offset: 0},
			},
		}}},
	}
}

func TestLag(t *testing.T) {
	client := lagFixture()
	lags, err := lag(context.Background(), client, "orders", "billing")
	if err != nil {
		t.Fatalf("lag: %v", err)
	}
	want := []PartitionLag{
		{Partition: 0, High: 10, Committed: 4, Lag: 6},
		{Partition: 1, High: 7, Committed: NoCommittedOffset, Lag: NoCommittedOffset},
		{Partition: 2, High: 0, Committed: 0, Lag: 0},
	}
	if !slices.Equal(lags, want) {
		t.Fatalf("lag = %+v, want %+v", lags, want)
	}
	// 元数据里分区是乱序的：请求与结果都要按分区号排好。
	wantTrace := []string{
		"metadata [orders]",
		"offsets orders [0@-1 1@-1 2@-1]",
		"fetch billing [0 1 2]",
	}
	if !slices.Equal(client.trace, wantTrace) {
		t.Fatalf("requests = %v, want %v", client.trace, wantTrace)
	}
}

// 没有分区的 topic 不需要再查高水位与已提交位移，返回空切片而不是 nil 或报错。
func TestLagEmptyTopic(t *testing.T) {
	client := lagFixture()
	name := "orders"
	client.metadata = &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{{Topic: &name}}}
	lags, err := lag(context.Background(), client, "orders", "billing")
	if err != nil {
		t.Fatalf("lag: %v", err)
	}
	if lags == nil || len(lags) != 0 {
		t.Fatalf("lag = %#v, want empty non-nil slice", lags)
	}
	if want := []string{"metadata [orders]"}; !slices.Equal(client.trace, want) {
		t.Fatalf("requests = %v, want %v", client.trace, want)
	}
}

func TestLagErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(*fakeLagClient)
		target error
	}{
		{"metadata request fails", func(c *fakeLagClient) { c.errAt = 1 }, errLagBoom},
		{"topic missing from metadata", func(c *fakeLagClient) {
			c.metadata.Topics = nil
		}, kerr.UnknownTopicOrPartition},
		{"unknown topic", func(c *fakeLagClient) {
			c.metadata.Topics[0].ErrorCode = kerr.UnknownTopicOrPartition.Code
		}, kerr.UnknownTopicOrPartition},
		{"partition metadata error", func(c *fakeLagClient) {
			c.metadata.Topics[0].Partitions[0].ErrorCode = kerr.LeaderNotAvailable.Code
		}, kerr.LeaderNotAvailable},
		{"offsets request fails", func(c *fakeLagClient) { c.errAt = 2 }, errLagBoom},
		{"high watermark error", func(c *fakeLagClient) {
			c.offsets.Topics[0].Partitions[1].ErrorCode = kerr.NotLeaderForPartition.Code
		}, kerr.NotLeaderForPartition},
		{"high watermark missing", func(c *fakeLagClient) {
			c.offsets.Topics[0].Partitions[1].Offset = -1
		}, nil},
		{"partition not answered", func(c *fakeLagClient) {
			c.offsets.Topics[0].Partitions = c.offsets.Topics[0].Partitions[:2]
		}, nil},
		{"fetch request fails", func(c *fakeLagClient) { c.errAt = 3 }, errLagBoom},
		{"group error", func(c *fakeLagClient) {
			c.fetch.ErrorCode = kerr.GroupAuthorizationFailed.Code
		}, kerr.GroupAuthorizationFailed},
		{"committed offset error", func(c *fakeLagClient) {
			c.fetch.Topics[0].Partitions[0].ErrorCode = kerr.UnknownTopicOrPartition.Code
		}, kerr.UnknownTopicOrPartition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := lagFixture()
			tc.setup(client)
			lags, err := lag(context.Background(), client, "orders", "billing")
			if err == nil {
				t.Fatalf("lag = %+v, want an error", lags)
			}
			if lags != nil {
				t.Errorf("lag returned %+v along with the error", lags)
			}
			if tc.target != nil && !errors.Is(err, tc.target) {
				t.Errorf("lag error = %v, want %v", err, tc.target)
			}
		})
	}
}

// 出错的分区要在错误里点名，监控日志才能直接定位到分区。
func TestLagErrorNamesPartition(t *testing.T) {
	client := lagFixture()
	client.offsets.Topics[0].Partitions[2].ErrorCode = kerr.NotLeaderForPartition.Code
	_, err := lag(context.Background(), client, "orders", "billing")
	if err == nil || !strings.Contains(err.Error(), "partition 2") {
		t.Fatalf("lag error = %v, want it to name partition 2", err)
	}
}

// 查询滞后量只把 OffsetFetch 压到 v7，其余协议沿用 franz-go 的稳定版本集，且不影响这个版本集本身。
func TestLagVersions(t *testing.T) {
	if got, _ := kversion.Stable().LookupMaxKeyVersion(int16(kmsg.OffsetFetch)); got <= maxOffsetFetchVersion {
		t.Fatalf("stable OffsetFetch max version = %d, should be above %d for this test to mean anything", got, maxOffsetFetchVersion)
	}
	versions := lagVersions()
	if got, ok := versions.LookupMaxKeyVersion(int16(kmsg.OffsetFetch)); !ok || got != maxOffsetFetchVersion {
		t.Fatalf("lag OffsetFetch max version = %d, %v, want %d", got, ok, maxOffsetFetchVersion)
	}
	stable := kversion.Stable()
	for _, key := range []kmsg.Key{kmsg.ListOffsets, kmsg.Metadata, kmsg.OffsetCommit, kmsg.Produce} {
		want, _ := stable.LookupMaxKeyVersion(int16(key))
		if got, _ := versions.LookupMaxKeyVersion(int16(key)); got != want {
			t.Errorf("lag max version of key %d = %d, want stable %d", key, got, want)
		}
	}
	if got, _ := kversion.Stable().LookupMaxKeyVersion(int16(kmsg.OffsetFetch)); got <= maxOffsetFetchVersion {
		t.Fatalf("lagVersions mutated the stable versions: OffsetFetch max = %d", got)
	}
}

// unreachableAddr 返回一个必然拒绝连接的本机地址。
func unreachableAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

// Lag 与 Receive 走同一套 destination / group 解析：逻辑名映射到物理 topic，
// 消费组按 Topics > 参数 > Default 的优先级选取，查询失败的错误里带上两者。
func TestReceiverLagResolution(t *testing.T) {
	broker := unreachableAddr(t)
	conn := ConnConfig{Brokers: []string{broker}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	receiver, err := NewReceiver(ReceiverConfig{
		Conn:    conn,
		Default: ConsumerConfig{Group: "default-group"},
		Topics: map[string]ConsumerConfig{
			"orders": {Topic: "orders-physical", Group: "configured"},
			"bare":   {},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}

	// 没有全局集群兜底时，未登记的 destination 才是 ErrUnknownTopic；有兜底时它走默认集群。
	// 这里也没有 Default.Group：没配置消费组、调用时又没传，才报 ErrGroupRequired。
	strict, err := NewReceiver(ReceiverConfig{
		Topics: map[string]ConsumerConfig{
			"orders": {Topic: "orders-physical", Group: "configured", Conn: &conn},
			"bare":   {Conn: &conn},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	if lags, err := strict.Lag(context.Background(), "unknown", "g"); !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("Lag unknown destination = %v, %v, want ErrUnknownTopic", lags, err)
	}
	if lags, err := strict.Lag(context.Background(), "bare", ""); !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("Lag without group = %v, %v, want ErrGroupRequired", lags, err)
	}

	for _, tc := range []struct {
		destination, group, want string
	}{
		{"orders", "argument", `lag of topic "orders-physical" (destination "orders") (group "configured")`},
		{"bare", "argument", `lag of topic "bare" (group "argument")`},
		{"other", "", `lag of topic "other" (group "default-group")`},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		lags, err := receiver.Lag(ctx, tc.destination, tc.group)
		cancel()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("Lag(%q, %q) = %v, %v, want error containing %q", tc.destination, tc.group, lags, err, tc.want)
		}
	}
}

func TestReceiverLagHonorsContext(t *testing.T) {
	receiver, err := NewReceiver(ReceiverConfig{
		Conn:    ConnConfig{Brokers: []string{unreachableAddr(t)}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
		Default: ConsumerConfig{Group: "g"},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if lags, err := receiver.Lag(ctx, "orders", ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("Lag with canceled ctx = %v, %v, want context.Canceled", lags, err)
	}
}
