package wecom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/google/uuid"
	"go.laravel.com/redis"
)

// ErrNoResponders 表示目标主题当前没有任何活跃订阅者处理该同步请求。
var ErrNoResponders = errors.New("wecom: no responders for subject")

// Subscription 表示一个活跃的消息主题订阅句柄。
type Subscription interface {
	Unsubscribe() error
}

// Bus 定义跨实例控制广播与同步 Request-Reply RPC 的消息总线契约。
type Bus interface {
	// Publish 向 subject 发布单向消息。
	Publish(ctx context.Context, subject string, data []byte) error
	// Subscribe 订阅 subject 上的单向消息。
	Subscribe(ctx context.Context, subject string, handler func(data []byte)) (Subscription, error)
	// SubscribeRequest 订阅 subject 上的同步 RPC 请求，handler 返回序列化后的响应字节。
	SubscribeRequest(ctx context.Context, subject string, handler func(ctx context.Context, data []byte) []byte) (Subscription, error)
	// Request 向 subject 发起同步 RPC 请求并等待应答；无在线订阅者时返回 ErrNoResponders。
	Request(ctx context.Context, subject string, data []byte) ([]byte, error)
	// NewInbox 生成全局唯一的临时回调主题名。
	NewInbox() string
}

type busRequestEnvelope struct {
	Reply string `json:"reply"`
	Data  []byte `json:"data"`
}

// RedisBus 基于 go.laravel.com/redis Pub/Sub（兼容单机与 Redis Cluster）实现跨实例消息总线。
type RedisBus struct {
	client redis.Client
	prefix string
}

// NewRedisBus 构造基于 Redis Pub/Sub 的跨实例消息总线；prefix 为空时默认使用 DefaultKeyPrefix + "bus:"。
func NewRedisBus(client redis.Client, prefix ...string) *RedisBus {
	p := DefaultKeyPrefix + "bus:"
	if len(prefix) > 0 && strings.TrimSpace(prefix[0]) != "" {
		p = strings.TrimSpace(prefix[0])
	}
	return &RedisBus{client: client, prefix: p}
}

func (b *RedisBus) channelName(subject string) string {
	return b.prefix + subject
}

// NewInbox 返回全局唯一的临时响应主题名。
func (b *RedisBus) NewInbox() string {
	return "inbox." + uuid.NewString()
}

// Publish 向 Redis 频道发布单向消息。
func (b *RedisBus) Publish(ctx context.Context, subject string, data []byte) error {
	if err := b.client.Publish(ctx, b.channelName(subject), data).Err(); err != nil {
		return fmt.Errorf("redis bus publish %s: %w", subject, err)
	}
	return nil
}

// Subscribe 订阅 Redis 频道并在确认订阅生效后返回，每条消息在独立回调中投递。
func (b *RedisBus) Subscribe(ctx context.Context, subject string, handler func(data []byte)) (Subscription, error) {
	ch := b.channelName(subject)
	ps := b.client.Subscribe(ctx, ch)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, fmt.Errorf("redis bus subscribe %s: %w", subject, err)
	}
	subCtx, cancel := context.WithCancel(context.Background())
	sub := &redisSubscription{ps: ps, cancel: cancel}
	go func() {
		msgCh := ps.Channel()
		for {
			select {
			case <-subCtx.Done():
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				handler([]byte(msg.Payload))
			}
		}
	}()
	return sub, nil
}

// SubscribeRequest 订阅 Redis 频道上的同步 RPC 请求并在协程中异步处理并回发应答。
func (b *RedisBus) SubscribeRequest(ctx context.Context, subject string, handler func(ctx context.Context, data []byte) []byte) (Subscription, error) {
	ch := b.channelName(subject)
	ps := b.client.Subscribe(ctx, ch)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, fmt.Errorf("redis bus subscribe request %s: %w", subject, err)
	}
	subCtx, cancel := context.WithCancel(context.Background())
	sub := &redisSubscription{ps: ps, cancel: cancel}
	go func() {
		msgCh := ps.Channel()
		for {
			select {
			case <-subCtx.Done():
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				var env busRequestEnvelope
				if err := json.Unmarshal([]byte(msg.Payload), &env); err != nil {
					slog.Warn("decode wecom redis rpc envelope failed", "subject", subject, "error", err)
					continue
				}
				go func(e busRequestEnvelope) {
					resp := handler(subCtx, e.Data)
					if e.Reply == "" {
						return
					}
					if err := b.client.Publish(context.Background(), b.channelName(e.Reply), resp).Err(); err != nil {
						slog.Warn("publish wecom redis rpc reply failed", "subject", subject, "error", err)
					}
				}(env)
			}
		}
	}()
	return sub, nil
}

// Request 先订阅临时应答频道再发布请求；若 PUBLISH 返回接收者数量为 0，立即返回 ErrNoResponders。
func (b *RedisBus) Request(ctx context.Context, subject string, data []byte) ([]byte, error) {
	replySubject := b.NewInbox()
	replyCh := b.channelName(replySubject)

	ps := b.client.Subscribe(ctx, replyCh)
	defer func() { _ = ps.Close() }()
	if _, err := ps.Receive(ctx); err != nil {
		return nil, fmt.Errorf("redis bus subscribe reply %s: %w", subject, err)
	}

	rawEnv, err := json.Marshal(busRequestEnvelope{Reply: replySubject, Data: data})
	if err != nil {
		return nil, fmt.Errorf("encode redis bus request %s: %w", subject, err)
	}
	receivers, err := b.client.Publish(ctx, b.channelName(subject), rawEnv).Result()
	if err != nil {
		return nil, fmt.Errorf("redis bus publish request %s: %w", subject, err)
	}
	if receivers == 0 {
		return nil, ErrNoResponders
	}

	msgCh := ps.Channel()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case msg, ok := <-msgCh:
		if !ok {
			return nil, ErrNoResponders
		}
		return []byte(msg.Payload), nil
	}
}

type redisSubscription struct {
	once   sync.Once
	ps     *redis.PubSub
	cancel context.CancelFunc
}

func (s *redisSubscription) Unsubscribe() error {
	var err error
	s.once.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		if s.ps != nil {
			err = s.ps.Close()
		}
	})
	return err
}

// MemoryBus 是进程内零外部依赖的消息总线实现，用于单元测试验证跨实例 RPC 与控制广播流程。
type MemoryBus struct {
	mu      sync.RWMutex
	subs    map[string]map[uint64]func([]byte)
	reqSubs map[string]map[uint64]func(context.Context, []byte) []byte
	nextID  uint64
}

// NewMemoryBus 构造进程内消息总线。
func NewMemoryBus() *MemoryBus {
	return &MemoryBus{
		subs:    map[string]map[uint64]func([]byte){},
		reqSubs: map[string]map[uint64]func(context.Context, []byte) []byte{},
	}
}

// NewInbox 生成进程内唯一的临时回调主题名。
func (*MemoryBus) NewInbox() string {
	return "inbox." + uuid.NewString()
}

// Publish 向所有已订阅 subject 的处理函数异步投递消息副本。
func (b *MemoryBus) Publish(_ context.Context, subject string, data []byte) error {
	b.mu.RLock()
	handlers := make([]func([]byte), 0, len(b.subs[subject]))
	for _, h := range b.subs[subject] {
		handlers = append(handlers, h)
	}
	b.mu.RUnlock()
	for _, h := range handlers {
		cp := append([]byte(nil), data...)
		go h(cp)
	}
	return nil
}

// Subscribe 订阅 subject 的单向消息。
func (b *MemoryBus) Subscribe(_ context.Context, subject string, handler func(data []byte)) (Subscription, error) {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	if b.subs[subject] == nil {
		b.subs[subject] = map[uint64]func([]byte){}
	}
	b.subs[subject][id] = handler
	b.mu.Unlock()
	return &memSubscription{remove: func() {
		b.mu.Lock()
		delete(b.subs[subject], id)
		if len(b.subs[subject]) == 0 {
			delete(b.subs, subject)
		}
		b.mu.Unlock()
	}}, nil
}

// SubscribeRequest 订阅 subject 的同步请求。
func (b *MemoryBus) SubscribeRequest(_ context.Context, subject string, handler func(ctx context.Context, data []byte) []byte) (Subscription, error) {
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	if b.reqSubs[subject] == nil {
		b.reqSubs[subject] = map[uint64]func(context.Context, []byte) []byte{}
	}
	b.reqSubs[subject][id] = handler
	b.mu.Unlock()
	return &memSubscription{remove: func() {
		b.mu.Lock()
		delete(b.reqSubs[subject], id)
		if len(b.reqSubs[subject]) == 0 {
			delete(b.reqSubs, subject)
		}
		b.mu.Unlock()
	}}, nil
}

// Request 向 subject 的首个在线订阅者发起同步请求并等待响应；无订阅者时返回 ErrNoResponders。
func (b *MemoryBus) Request(ctx context.Context, subject string, data []byte) ([]byte, error) {
	b.mu.RLock()
	var handler func(context.Context, []byte) []byte
	for _, h := range b.reqSubs[subject] {
		handler = h
		break
	}
	b.mu.RUnlock()
	if handler == nil {
		return nil, ErrNoResponders
	}
	resCh := make(chan []byte, 1)
	go func() {
		cp := append([]byte(nil), data...)
		resCh <- handler(ctx, cp)
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case resp := <-resCh:
		return resp, nil
	}
}

type memSubscription struct {
	once   sync.Once
	remove func()
}

func (s *memSubscription) Unsubscribe() error {
	s.once.Do(func() {
		if s.remove != nil {
			s.remove()
		}
	})
	return nil
}
