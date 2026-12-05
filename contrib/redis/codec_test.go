package redis

import (
	"bytes"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/lynxland/messaging-go"
)

// streamEntry 模拟 XREADGROUP 返回的条目：go-redis 把字段值解码为字符串。
func streamEntry(id string, m *messaging.Message) goredis.XMessage {
	xm := goredis.XMessage{ID: id, Values: make(map[string]interface{})}
	for k, v := range encodeStreamEntry(m) {
		switch v := v.(type) {
		case []byte:
			xm.Values[k] = string(v)
		case string:
			xm.Values[k] = v
		}
	}
	return xm
}

func TestStreamEntryRoundTrip(t *testing.T) {
	m := messaging.NewMessage([]byte{0x00, 0x01, 0xff, 'a'},
		messaging.WithKey("o-1"),
		messaging.WithHeader("content-type", "application/json"),
		messaging.WithHeader("traceparent", "00-trace-span-01"),
	)

	got := decodeStreamEntry("orders", "stream_orders_dev", streamEntry("1700000000000-5", m))
	if got.Destination != "orders" || got.Key != "o-1" || !bytes.Equal(got.Payload, m.Payload) {
		t.Fatalf("unexpected message %+v", got)
	}
	if got.Header("content-type") != "application/json" || got.Header("traceparent") != "00-trace-span-01" {
		t.Fatalf("headers = %v", got.Headers)
	}
	if phys, ok := Stream(got); !ok || phys != "stream_orders_dev" {
		t.Fatalf("Stream = %q, %v", phys, ok)
	}
	if id, ok := StreamID(got); !ok || id != "1700000000000-5" {
		t.Fatalf("StreamID = %q, %v", id, ok)
	}
	ts, ok := Timestamp(got)
	if !ok || !ts.Equal(time.UnixMilli(1700000000000).UTC()) {
		t.Fatalf("Timestamp = %v, %v", ts, ok)
	}
	if _, ok := Channel(got); ok {
		t.Fatalf("stream messages should not carry a channel")
	}
}

func TestDecodeStreamEntryIgnoresUnknownFields(t *testing.T) {
	xm := goredis.XMessage{ID: "1-0", Values: map[string]interface{}{
		"payload": "hello",
		"junk":    "ignored",
		"h:a":     "1",
	}}
	got := decodeStreamEntry("orders", "orders", xm)
	if string(got.Payload) != "hello" || got.Key != "" || got.Header("a") != "1" || len(got.Headers) != 1 {
		t.Fatalf("unexpected message %+v, headers %v", got, got.Headers)
	}
}

func TestTimestampWithoutStreamID(t *testing.T) {
	if _, ok := Timestamp(messaging.NewMessage(nil)); ok {
		t.Fatalf("Timestamp should be unavailable without a stream ID")
	}
	msg := messaging.NewMessage(nil)
	msg.Metadata = map[string]any{MetaStreamID: "abc-0"}
	if _, ok := Timestamp(msg); ok {
		t.Fatalf("Timestamp should reject a malformed stream ID")
	}
}

func TestPubSubEnvelopeRoundTrip(t *testing.T) {
	m := messaging.NewMessage([]byte{0x00, 0xff, 'x'},
		messaging.WithKey("o-1"),
		messaging.WithHeader("content-type", "application/json"),
		messaging.WithHeader("h:", "colon"),
	)
	encoded, err := encodePubSub(m)
	if err != nil {
		t.Fatalf("encodePubSub: %v", err)
	}
	key, headers, body := decodePubSub(encoded)
	if key != "o-1" || !bytes.Equal(body, m.Payload) || len(headers) != 2 || headers["content-type"] != "application/json" || headers["h:"] != "colon" {
		t.Fatalf("round trip mismatch: key=%q headers=%v body=%x", key, headers, body)
	}
}

func TestPubSubEnvelopeWithoutKeyAndHeaders(t *testing.T) {
	encoded, err := encodePubSub(messaging.NewMessage([]byte("body")))
	if err != nil {
		t.Fatalf("encodePubSub: %v", err)
	}
	key, headers, body := decodePubSub(encoded)
	if key != "" || headers != nil || string(body) != "body" {
		t.Fatalf("round trip mismatch: key=%q headers=%v body=%q", key, headers, body)
	}
}

// 不是本库编码的载荷、以及内容损坏的信封，都整段按原始消息体透传。
func TestPubSubEnvelopePassesThrough(t *testing.T) {
	cases := map[string][]byte{
		"plain":           []byte("hello from redis-cli"),
		"empty":           nil,
		"magic only":      []byte("MG1"),
		"unknown version": []byte("MG2\x01\x00\x00\x00\x00body"),
		"truncated":       append([]byte("MG1\x01\x00\x05ab"), "payload"...),
	}
	for name, payload := range cases {
		key, headers, body := decodePubSub(payload)
		if key != "" || headers != nil || !bytes.Equal(body, payload) {
			t.Fatalf("%s: key=%q headers=%v body=%q, want raw passthrough", name, key, headers, body)
		}
	}
}

func TestPubSubEnvelopeRejectsOversizedFields(t *testing.T) {
	tooLong := strings.Repeat("k", int(maxUint16)+1)
	if _, err := encodePubSub(messaging.NewMessage(nil, messaging.WithKey(tooLong))); err == nil {
		t.Fatalf("an oversized key should fail to encode")
	}
	if _, err := encodePubSub(messaging.NewMessage(nil, messaging.WithHeader(tooLong, "v"))); err == nil {
		t.Fatalf("an oversized header name should fail to encode")
	}
}

func TestResolveChannels(t *testing.T) {
	c := resolvedShards{shards: 3}
	channels, err := c.resolveChannels("orders")
	if err != nil || strings.Join(channels, ",") != "orders#0,orders#1,orders#2" {
		t.Fatalf("resolveChannels = %v, %v", channels, err)
	}

	// 显式登记优先于按数量生成。
	c.channels = map[string][]string{"orders": {"orders-a", "orders-b"}}
	channels, err = c.resolveChannels("orders")
	if err != nil || strings.Join(channels, ",") != "orders-a,orders-b" {
		t.Fatalf("resolveChannels = %v, %v", channels, err)
	}

	if _, err := (resolvedShards{}).resolveChannels("orders"); err == nil {
		t.Fatalf("resolveChannels should fail without shards or explicit channels")
	}
}

func TestPickChannel(t *testing.T) {
	channels := []string{"a", "b", "c"}

	// 有 Key：由 Key 的哈希固定分片，多次调用结果一致。
	want := channels[fnv32a("o-1")%uint32(len(channels))]
	for range 10 {
		if got := pickChannel(channels, "o-1", nil); got != want {
			t.Fatalf("pickChannel(key) = %q, want %q", got, want)
		}
	}

	// 没有 Key：轮询。
	var rr atomic.Uint64
	var got []string
	for range 7 {
		got = append(got, pickChannel(channels, "", &rr))
	}
	if strings.Join(got, ",") != "a,b,c,a,b,c,a" {
		t.Fatalf("round robin = %v", got)
	}
}
