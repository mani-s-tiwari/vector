package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/types"
)

// Handler processes a message received from a subscription.
type Handler func(*types.Message) error

// Subscription represents one caller's subscription to a channel.
type Subscription interface {
	Channel() string
	Unsubscribe(ctx context.Context) error
}

// Manager handles pub/sub across the distributed system.
type Manager interface {
	Publish(ctx context.Context, channel string, message *types.Message) error
	Subscribe(ctx context.Context, channel string, handler Handler) (Subscription, error)
	BroadcastToRoom(ctx context.Context, roomID string, message *types.Message) error
	Close() error
	IsReady() bool
}

// RedisManager implements Manager using Redis.
type RedisManager struct {
	client *redis.Client
	logger *logrus.Logger
	ctx    context.Context
	cancel context.CancelFunc
	ready  atomic.Bool
}

// NATSManager implements Manager using NATS.
type NATSManager struct {
	conn   *nats.Conn
	logger *logrus.Logger
	ctx    context.Context
	cancel context.CancelFunc
	ready  atomic.Bool
}

// MemoryManager implements Manager using in-memory channels.
type MemoryManager struct {
	subscribers map[string]map[uint64]chan *types.Message
	mu          sync.RWMutex
	logger      *logrus.Logger
	ctx         context.Context
	cancel      context.CancelFunc
	ready       atomic.Bool
	nextID      atomic.Uint64
}

type RedisSubscription struct {
	channel string
	pubsub  *redis.PubSub
	cancel  context.CancelFunc
	once    sync.Once
	err     error
}

type NATSSubscription struct {
	channel string
	sub     *nats.Subscription
	done    chan struct{}
	once    sync.Once
	err     error
}

type MemorySubscription struct {
	manager *MemoryManager
	channel string
	id      uint64
	done    chan struct{}
	once    sync.Once
}

func NewManager(cfg *config.Config, logger *logrus.Logger) (Manager, error) {
	switch cfg.PubSubType {
	case "redis":
		return NewRedisManager(cfg, logger)
	case "nats":
		return NewNATSManager(cfg, logger)
	case "memory":
		return NewMemoryManager(logger)
	default:
		return nil, fmt.Errorf("unknown pubsub type: %s", cfg.PubSubType)
	}
}

// Redis Implementation
func NewRedisManager(cfg *config.Config, logger *logrus.Logger) (*RedisManager, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		DB:       cfg.RedisDB,
		Password: cfg.RedisPassword,
	})

	ctx, cancel := context.WithCancel(context.Background())

	rm := &RedisManager{
		client: client,
		logger: logger,
		ctx:    ctx,
		cancel: cancel,
	}

	if err := client.Ping(ctx).Err(); err != nil {
		cancel()
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	rm.ready.Store(true)
	logger.Info("Redis pub/sub initialized")
	return rm, nil
}

func (rm *RedisManager) Publish(ctx context.Context, channel string, message *types.Message) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}
	return rm.client.Publish(ctx, channel, data).Err()
}

func (rm *RedisManager) Subscribe(ctx context.Context, channel string, handler Handler) (Subscription, error) {
	if channel == "" {
		return nil, fmt.Errorf("channel required")
	}

	subCtx, cancel := context.WithCancel(rm.ctx)
	redisPubSub := rm.client.Subscribe(subCtx, channel)
	if _, err := redisPubSub.Receive(subCtx); err != nil {
		cancel()
		_ = redisPubSub.Close()
		return nil, fmt.Errorf("failed to subscribe to Redis channel %q: %w", channel, err)
	}

	subscription := &RedisSubscription{
		channel: channel,
		pubsub:  redisPubSub,
		cancel:  cancel,
	}

	go func() {
		defer subscription.Unsubscribe(context.Background())

		ch := redisPubSub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case <-subCtx.Done():
				return
			case msg, ok := <-ch:
				if !ok || msg == nil {
					return
				}

				var parsed types.Message
				if err := json.Unmarshal([]byte(msg.Payload), &parsed); err != nil {
					rm.logger.Errorf("Failed to unmarshal message: %v", err)
					continue
				}

				if err := handler(&parsed); err != nil {
					rm.logger.Errorf("Handler error: %v", err)
				}
			}
		}
	}()

	return subscription, nil
}

func (s *RedisSubscription) Channel() string {
	return s.channel
}

func (s *RedisSubscription) Unsubscribe(ctx context.Context) error {
	s.once.Do(func() {
		s.cancel()
		if err := s.pubsub.Unsubscribe(ctx, s.channel); err != nil {
			s.err = err
		}
		if err := s.pubsub.Close(); s.err == nil && err != nil {
			s.err = err
		}
	})
	return s.err
}

func (rm *RedisManager) BroadcastToRoom(ctx context.Context, roomID string, message *types.Message) error {
	return rm.Publish(ctx, fmt.Sprintf("room:%s", roomID), message)
}

func (rm *RedisManager) Close() error {
	rm.cancel()
	rm.ready.Store(false)
	return rm.client.Close()
}

func (rm *RedisManager) IsReady() bool {
	return rm.ready.Load()
}

// NATS Implementation
func NewNATSManager(cfg *config.Config, logger *logrus.Logger) (*NATSManager, error) {
	if len(cfg.NATSServers) == 0 {
		return nil, fmt.Errorf("at least one NATS server is required")
	}

	conn, err := nats.Connect(cfg.NATSServers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	nm := &NATSManager{
		conn:   conn,
		logger: logger,
		ctx:    ctx,
		cancel: cancel,
	}
	nm.ready.Store(true)

	logger.Info("NATS pub/sub initialized")
	return nm, nil
}

func (nm *NATSManager) Publish(ctx context.Context, channel string, message *types.Message) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}
	return nm.conn.Publish(channel, data)
}

func (nm *NATSManager) Subscribe(ctx context.Context, channel string, handler Handler) (Subscription, error) {
	if channel == "" {
		return nil, fmt.Errorf("channel required")
	}

	natsSub, err := nm.conn.Subscribe(channel, func(msg *nats.Msg) {
		var parsed types.Message
		if err := json.Unmarshal(msg.Data, &parsed); err != nil {
			nm.logger.Errorf("Failed to unmarshal message: %v", err)
			return
		}
		if err := handler(&parsed); err != nil {
			nm.logger.Errorf("Handler error: %v", err)
		}
	})
	if err != nil {
		return nil, err
	}

	subscription := &NATSSubscription{
		channel: channel,
		sub:     natsSub,
		done:    make(chan struct{}),
	}

	go func() {
		select {
		case <-ctx.Done():
			_ = subscription.Unsubscribe(context.Background())
		case <-nm.ctx.Done():
			_ = subscription.Unsubscribe(context.Background())
		case <-subscription.done:
		}
	}()

	return subscription, nil
}

func (s *NATSSubscription) Channel() string {
	return s.channel
}

func (s *NATSSubscription) Unsubscribe(ctx context.Context) error {
	s.once.Do(func() {
		s.err = s.sub.Unsubscribe()
		close(s.done)
	})
	return s.err
}

func (nm *NATSManager) BroadcastToRoom(ctx context.Context, roomID string, message *types.Message) error {
	return nm.Publish(ctx, fmt.Sprintf("room:%s", roomID), message)
}

func (nm *NATSManager) Close() error {
	nm.cancel()
	nm.ready.Store(false)
	nm.conn.Close()
	return nil
}

func (nm *NATSManager) IsReady() bool {
	return nm.ready.Load() && nm.conn.IsConnected()
}

// Memory Implementation (for development/testing)
func NewMemoryManager(logger *logrus.Logger) (*MemoryManager, error) {
	ctx, cancel := context.WithCancel(context.Background())

	mm := &MemoryManager{
		subscribers: make(map[string]map[uint64]chan *types.Message),
		logger:      logger,
		ctx:         ctx,
		cancel:      cancel,
	}
	mm.ready.Store(true)

	logger.Info("Memory pub/sub initialized (development only)")
	return mm, nil
}

func (mm *MemoryManager) Publish(ctx context.Context, channel string, message *types.Message) error {
	mm.mu.RLock()
	subs := make([]chan *types.Message, 0, len(mm.subscribers[channel]))
	for _, ch := range mm.subscribers[channel] {
		subs = append(subs, ch)
	}
	mm.mu.RUnlock()

	for _, ch := range subs {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ch <- message:
		default:
			mm.logger.Warn("Subscriber channel full, dropping message")
		}
	}
	return nil
}

func (mm *MemoryManager) Subscribe(ctx context.Context, channel string, handler Handler) (Subscription, error) {
	if channel == "" {
		return nil, fmt.Errorf("channel required")
	}

	id := mm.nextID.Add(1)
	ch := make(chan *types.Message, 100)
	subscription := &MemorySubscription{
		manager: mm,
		channel: channel,
		id:      id,
		done:    make(chan struct{}),
	}

	mm.mu.Lock()
	if _, ok := mm.subscribers[channel]; !ok {
		mm.subscribers[channel] = make(map[uint64]chan *types.Message)
	}
	mm.subscribers[channel][id] = ch
	mm.mu.Unlock()

	go func() {
		defer subscription.Unsubscribe(context.Background())

		for {
			select {
			case <-ctx.Done():
				return
			case <-mm.ctx.Done():
				return
			case <-subscription.done:
				return
			case msg := <-ch:
				if msg == nil {
					continue
				}
				if err := handler(msg); err != nil {
					mm.logger.Errorf("Handler error: %v", err)
				}
			}
		}
	}()

	return subscription, nil
}

func (s *MemorySubscription) Channel() string {
	return s.channel
}

func (s *MemorySubscription) Unsubscribe(ctx context.Context) error {
	s.once.Do(func() {
		s.manager.mu.Lock()
		if subs, ok := s.manager.subscribers[s.channel]; ok {
			delete(subs, s.id)
			if len(subs) == 0 {
				delete(s.manager.subscribers, s.channel)
			}
		}
		s.manager.mu.Unlock()
		close(s.done)
	})
	return nil
}

func (mm *MemoryManager) BroadcastToRoom(ctx context.Context, roomID string, message *types.Message) error {
	return mm.Publish(ctx, fmt.Sprintf("room:%s", roomID), message)
}

func (mm *MemoryManager) Close() error {
	mm.cancel()
	mm.ready.Store(false)
	return nil
}

func (mm *MemoryManager) IsReady() bool {
	return mm.ready.Load()
}
