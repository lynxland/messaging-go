package messaging

import (
	"strings"
	"testing"
)

type order struct {
	ID    string `json:"id"`
	Price int    `json:"price"`
}

func TestJSONMarshaler(t *testing.T) {
	c := JSONMarshaler{}
	if c.ContentType() != ContentTypeJSON {
		t.Fatalf("content type = %q", c.ContentType())
	}

	data, err := c.Marshal(order{ID: "o-1", Price: 9})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(data) != `{"id":"o-1","price":9}` {
		t.Fatalf("Marshal = %s", data)
	}

	var got order
	if err := c.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got != (order{ID: "o-1", Price: 9}) {
		t.Fatalf("Unmarshal = %+v", got)
	}
}

func TestRawMarshaler(t *testing.T) {
	c := RawMarshaler{}
	if c.ContentType() != ContentTypeOctetStream {
		t.Fatalf("content type = %q", c.ContentType())
	}

	for _, in := range []any{[]byte("abc"), "abc"} {
		data, err := c.Marshal(in)
		if err != nil || string(data) != "abc" {
			t.Fatalf("Marshal(%T) = %q, %v", in, data, err)
		}
	}
	if _, err := c.Marshal(42); err == nil {
		t.Fatalf("Marshal(int) should fail")
	}

	src := []byte("hello")
	var b []byte
	if err := c.Unmarshal(src, &b); err != nil {
		t.Fatalf("Unmarshal into *[]byte: %v", err)
	}
	b[0] = 'j'
	if string(src) != "hello" || string(b) != "jello" {
		t.Fatalf("Unmarshal must copy: src=%q dst=%q", src, b)
	}

	var s string
	if err := c.Unmarshal(src, &s); err != nil || s != "hello" {
		t.Fatalf("Unmarshal into *string = %q, %v", s, err)
	}
	if err := c.Unmarshal(src, new(int)); err == nil {
		t.Fatalf("Unmarshal into *int should fail")
	}
}

func TestUnmarshalErrorWrapsContext(t *testing.T) {
	err := unmarshal(JSONMarshaler{}, []byte("{"), new(order))
	if err == nil || !strings.Contains(err.Error(), "unmarshal payload") {
		t.Fatalf("decode errors should be wrapped with context, got %v", err)
	}
	_, err = marshal(JSONMarshaler{}, make(chan int))
	if err == nil || !strings.Contains(err.Error(), "marshal payload") {
		t.Fatalf("encode errors should be wrapped with context, got %v", err)
	}
}
