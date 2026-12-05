package messaging

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
)

// SenderRouterConfig 配置生产端路由器：按目的地把消息分发到不同的 Sender（例如不同引擎或集群）。
//
// 匹配优先级：Routes（精确）> Prefixes（最长前缀优先）> Default（兜底）。
// Default 可以为 nil，此时至少需要配置一条 Routes 或 Prefixes 规则；未命中时 Send 返回 ErrNoRoute。
type SenderRouterConfig struct {
	// Default 兜底目标，可为 nil。
	Default Sender
	// Routes 按逻辑目的地精确匹配。
	Routes map[string]Sender
	// Prefixes 按逻辑目的地前缀匹配，多个命中时取最长前缀。
	Prefixes map[string]Sender
}

// SenderRouter 实现 Sender，把不同目的地的消息分发到对应的底层 Sender。
// 构造后路由表不可变，热路径并发读无锁；Close 幂等且按底层实例去重关闭。
type SenderRouter struct {
	fallback Sender
	routes   map[string]Sender
	prefixes []senderPrefix
	targets  []Sender

	closeOnce sync.Once
	closeErr  error
}

type senderPrefix struct {
	prefix string
	sender Sender
}

var _ Sender = (*SenderRouter)(nil)

// NewSenderRouter 创建生产端路由器并校验路由表。
func NewSenderRouter(cfg SenderRouterConfig) (*SenderRouter, error) {
	if cfg.Default == nil && len(cfg.Routes) == 0 && len(cfg.Prefixes) == 0 {
		return nil, fmt.Errorf("messaging: sender router requires a default or at least one route")
	}
	var routes map[string]Sender
	if len(cfg.Routes) > 0 {
		routes = make(map[string]Sender, len(cfg.Routes))
		for dest, s := range cfg.Routes {
			if dest == "" {
				return nil, fmt.Errorf("messaging: sender route destination must not be empty")
			}
			if s == nil {
				return nil, fmt.Errorf("messaging: sender route for %q: %w", dest, ErrNilSender)
			}
			routes[dest] = s
		}
	}
	var prefixes []senderPrefix
	if len(cfg.Prefixes) > 0 {
		prefixes = make([]senderPrefix, 0, len(cfg.Prefixes))
		for p, s := range cfg.Prefixes {
			if p == "" {
				return nil, fmt.Errorf("messaging: sender route prefix must not be empty")
			}
			if s == nil {
				return nil, fmt.Errorf("messaging: sender prefix route for %q: %w", p, ErrNilSender)
			}
			prefixes = append(prefixes, senderPrefix{prefix: p, sender: s})
		}
		slices.SortFunc(prefixes, func(a, b senderPrefix) int {
			if c := cmp.Compare(len(b.prefix), len(a.prefix)); c != 0 {
				return c
			}
			return cmp.Compare(a.prefix, b.prefix)
		})
	}

	var all []Sender
	if cfg.Default != nil {
		all = append(all, cfg.Default)
	}
	for _, s := range routes {
		all = append(all, s)
	}
	for _, p := range prefixes {
		all = append(all, p.sender)
	}

	return &SenderRouter{
		fallback: cfg.Default,
		routes:   routes,
		prefixes: prefixes,
		targets:  dedupTargets(all),
	}, nil
}

// Send 按路由表查找目标 Sender 并转发消息。
func (r *SenderRouter) Send(ctx context.Context, destination string, msgs ...*Message) error {
	target := r.resolve(destination)
	if target == nil {
		return fmt.Errorf("%w: %q", ErrNoRoute, destination)
	}
	return target.Send(ctx, destination, msgs...)
}

func (r *SenderRouter) resolve(destination string) Sender {
	if s, ok := r.routes[destination]; ok {
		return s
	}
	for _, p := range r.prefixes {
		if strings.HasPrefix(destination, p.prefix) {
			return p.sender
		}
	}
	return r.fallback
}

// Close 关闭全部唯一的底层 Sender（含兜底目标）。重复调用幂等。
func (r *SenderRouter) Close() error {
	r.closeOnce.Do(func() {
		var errs []error
		for _, s := range r.targets {
			if err := s.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

// RouteGroup 是消费端路由器按（目的地，消费组）精确匹配的键。
type RouteGroup struct {
	Destination string
	Group       string
}

// ReceiverRouterConfig 配置消费端路由器：按订阅把消费分发到不同的 Receiver（例如不同引擎或集群）。
//
// 匹配优先级：Groups（精确目的地+消费组）> Routes（精确目的地）> Prefixes（最长前缀优先）> Default（兜底）。
// Default 可以为 nil，此时至少需要配置一条路由规则；未命中时 Receive 返回 ErrNoRoute。
type ReceiverRouterConfig struct {
	// Default 兜底目标，可为 nil。
	Default Receiver
	// Routes 按逻辑目的地精确匹配。
	Routes map[string]Receiver
	// Groups 按（逻辑目的地，消费组）精确匹配，优先于 Routes。
	Groups map[RouteGroup]Receiver
	// Prefixes 按逻辑目的地前缀匹配，多个命中时取最长前缀。
	Prefixes map[string]Receiver
}

// ReceiverRouter 实现 Receiver，把不同订阅分发到对应的底层 Receiver。
// 构造后路由表不可变，并发读无锁；Close 幂等且按底层实例去重关闭。
type ReceiverRouter struct {
	fallback Receiver
	routes   map[string]Receiver
	groups   map[RouteGroup]Receiver
	prefixes []receiverPrefix
	targets  []Receiver

	closeOnce sync.Once
	closeErr  error
}

type receiverPrefix struct {
	prefix   string
	receiver Receiver
}

var _ Receiver = (*ReceiverRouter)(nil)

// NewReceiverRouter 创建消费端路由器并校验路由表。
func NewReceiverRouter(cfg ReceiverRouterConfig) (*ReceiverRouter, error) {
	if cfg.Default == nil && len(cfg.Routes) == 0 && len(cfg.Groups) == 0 && len(cfg.Prefixes) == 0 {
		return nil, fmt.Errorf("messaging: receiver router requires a default or at least one route")
	}
	var routes map[string]Receiver
	if len(cfg.Routes) > 0 {
		routes = make(map[string]Receiver, len(cfg.Routes))
		for dest, rec := range cfg.Routes {
			if dest == "" {
				return nil, fmt.Errorf("messaging: receiver route destination must not be empty")
			}
			if rec == nil {
				return nil, fmt.Errorf("messaging: receiver route for %q: %w", dest, ErrNilReceiver)
			}
			routes[dest] = rec
		}
	}
	var groups map[RouteGroup]Receiver
	if len(cfg.Groups) > 0 {
		groups = make(map[RouteGroup]Receiver, len(cfg.Groups))
		for k, rec := range cfg.Groups {
			if k.Destination == "" || k.Group == "" {
				return nil, fmt.Errorf("messaging: receiver group route requires both destination and group")
			}
			if rec == nil {
				return nil, fmt.Errorf("messaging: receiver group route for %q/%q: %w", k.Destination, k.Group, ErrNilReceiver)
			}
			groups[k] = rec
		}
	}
	var prefixes []receiverPrefix
	if len(cfg.Prefixes) > 0 {
		prefixes = make([]receiverPrefix, 0, len(cfg.Prefixes))
		for p, rec := range cfg.Prefixes {
			if p == "" {
				return nil, fmt.Errorf("messaging: receiver route prefix must not be empty")
			}
			if rec == nil {
				return nil, fmt.Errorf("messaging: receiver prefix route for %q: %w", p, ErrNilReceiver)
			}
			prefixes = append(prefixes, receiverPrefix{prefix: p, receiver: rec})
		}
		slices.SortFunc(prefixes, func(a, b receiverPrefix) int {
			if c := cmp.Compare(len(b.prefix), len(a.prefix)); c != 0 {
				return c
			}
			return cmp.Compare(a.prefix, b.prefix)
		})
	}

	var all []Receiver
	if cfg.Default != nil {
		all = append(all, cfg.Default)
	}
	for rec := range maps.Values(routes) {
		all = append(all, rec)
	}
	for rec := range maps.Values(groups) {
		all = append(all, rec)
	}
	for _, p := range prefixes {
		all = append(all, p.receiver)
	}

	return &ReceiverRouter{
		fallback: cfg.Default,
		routes:   routes,
		groups:   groups,
		prefixes: prefixes,
		targets:  dedupTargets(all),
	}, nil
}

// Receive 按路由表查找目标 Receiver 并启动消费。
func (r *ReceiverRouter) Receive(ctx context.Context, sub Subscription, handler HandlerFunc) error {
	target := r.resolve(sub)
	if target == nil {
		return fmt.Errorf("%w: %q", ErrNoRoute, sub.Destination)
	}
	return target.Receive(ctx, sub, handler)
}

func (r *ReceiverRouter) resolve(sub Subscription) Receiver {
	if sub.Group != "" {
		if rec, ok := r.groups[RouteGroup{Destination: sub.Destination, Group: sub.Group}]; ok {
			return rec
		}
	}
	if rec, ok := r.routes[sub.Destination]; ok {
		return rec
	}
	for _, p := range r.prefixes {
		if strings.HasPrefix(sub.Destination, p.prefix) {
			return p.receiver
		}
	}
	return r.fallback
}

// Close 关闭全部唯一的底层 Receiver（含兜底目标）。重复调用幂等。
func (r *ReceiverRouter) Close() error {
	r.closeOnce.Do(func() {
		var errs []error
		for _, rec := range r.targets {
			if err := rec.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

// dedupTargets 按底层实例去重，避免同一 Sender / Receiver 挂在多条路由下时被重复 Close。
// 对不可比较的值类型（例如包含 slice 的非指针实现）直接保留，避免 map 键 panic。
func dedupTargets[T any](items []T) []T {
	seen := make(map[any]struct{}, len(items))
	out := make([]T, 0, len(items))
	for _, item := range items {
		t := reflect.TypeOf(item)
		if t != nil && t.Comparable() {
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
		}
		out = append(out, item)
	}
	return out
}
