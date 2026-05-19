package rooms

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/pubsub"
	"github.com/mani-s-tiwari/vector/internal/types"
)

// Manager handles room lifecycle and coordination.
type Manager struct {
	cfg     *config.Config
	logger  *logrus.Logger
	pubsub  pubsub.Manager
	rooms   map[string]*types.Room
	roomsMu sync.RWMutex

	connections map[string]*types.Connection
	connMu      sync.RWMutex

	eventLog   map[string][]types.Event // roomID -> events
	eventLogMu sync.RWMutex

	rateLimits  map[string]*types.RateLimit
	rateLimitMu sync.RWMutex

	ctx    context.Context
	cancel context.CancelFunc
	ready  atomic.Bool
}

// NewManager creates a new room manager.
func NewManager(cfg *config.Config, logger *logrus.Logger, ps pubsub.Manager) *Manager {
	ctx, cancel := context.WithCancel(context.Background())

	rm := &Manager{
		cfg:         cfg,
		logger:      logger,
		pubsub:      ps,
		rooms:       make(map[string]*types.Room),
		connections: make(map[string]*types.Connection),
		eventLog:    make(map[string][]types.Event),
		rateLimits:  make(map[string]*types.RateLimit),
		ctx:         ctx,
		cancel:      cancel,
	}
	rm.ready.Store(true)

	go rm.cleanupInactiveRooms()
	go rm.syncPresence()
	go rm.pruneRateLimits()

	logger.Info("Room manager initialized")
	return rm
}

// CreateRoom creates a new room with an auto-generated ID.
func (rm *Manager) CreateRoom(ctx context.Context, name string, maxSize int, ownerID string) (*types.Room, error) {
	return rm.createRoom(ctx, uuid.New().String(), name, maxSize, ownerID)
}

// EnsureRoom returns an existing room or creates it with the requested ID.
func (rm *Manager) EnsureRoom(ctx context.Context, roomID string, ownerID string) (*types.Room, error) {
	if roomID == "" {
		return nil, fmt.Errorf("room_id required")
	}

	rm.roomsMu.RLock()
	room, exists := rm.rooms[roomID]
	rm.roomsMu.RUnlock()
	if exists {
		return room, nil
	}

	return rm.createRoom(ctx, roomID, roomID, rm.cfg.MaxRoomSize, ownerID)
}

func (rm *Manager) createRoom(ctx context.Context, roomID, name string, maxSize int, ownerID string) (*types.Room, error) {
	if roomID == "" {
		return nil, fmt.Errorf("room_id required")
	}
	if name == "" {
		name = roomID
	}
	if maxSize <= 0 {
		maxSize = rm.cfg.MaxRoomSize
	}

	room := types.NewRoom(roomID, name, maxSize)
	room.OwnerNodeID = rm.cfg.NodeID

	rm.roomsMu.Lock()
	if existing, ok := rm.rooms[roomID]; ok {
		rm.roomsMu.Unlock()
		return existing, nil
	}
	if rm.cfg.MaxConcurrentRooms > 0 && len(rm.rooms) >= rm.cfg.MaxConcurrentRooms {
		rm.roomsMu.Unlock()
		return nil, fmt.Errorf("max concurrent rooms reached")
	}
	rm.rooms[roomID] = room
	rm.roomsMu.Unlock()

	msg := types.NewMessage("room_created", rm.cfg.NodeID, roomID, map[string]interface{}{
		"room_id":  roomID,
		"name":     name,
		"max_size": maxSize,
		"owner_id": ownerID,
	})
	if err := rm.pubsub.BroadcastToRoom(ctx, roomID, msg); err != nil {
		rm.logger.Errorf("Failed to publish room creation event: %v", err)
	}

	rm.logger.WithFields(logrus.Fields{
		"room_id": roomID,
		"name":    name,
	}).Info("Room created")

	return room, nil
}

// JoinRoom adds a user connection to a room, creating the room if needed.
func (rm *Manager) JoinRoom(ctx context.Context, roomID, userID string, connID string) error {
	if userID == "" {
		return fmt.Errorf("user_id required")
	}
	if connID == "" {
		return fmt.Errorf("conn_id required")
	}
	if _, err := rm.EnsureRoom(ctx, roomID, userID); err != nil {
		return err
	}

	now := time.Now()
	presence := types.NewPresence(userID, roomID, "online")
	presence.NodeID = rm.cfg.NodeID
	presence.LastSeen = now.UnixMilli()

	rm.roomsMu.Lock()
	room, exists := rm.rooms[roomID]
	if !exists {
		rm.roomsMu.Unlock()
		return fmt.Errorf("room not found: %s", roomID)
	}
	if _, alreadyPresent := room.Presence[userID]; !alreadyPresent && len(room.Presence) >= room.MaxSize {
		rm.roomsMu.Unlock()
		return fmt.Errorf("room is full")
	}
	room.Presence[userID] = presence
	room.UpdatedAt = now
	room.LastActivityTime = now
	rm.roomsMu.Unlock()

	conn := &types.Connection{
		ID:            connID,
		UserID:        userID,
		RoomID:        roomID,
		NodeID:        rm.cfg.NodeID,
		ConnectedAt:   now,
		LastHeartbeat: now,
	}

	rm.connMu.Lock()
	rm.connections[connID] = conn
	rm.connMu.Unlock()

	msg := types.NewMessage("presence_join", userID, roomID, map[string]interface{}{
		"user_id": userID,
		"status":  "online",
	})
	if err := rm.pubsub.BroadcastToRoom(ctx, roomID, msg); err != nil {
		rm.logger.Errorf("Failed to broadcast join: %v", err)
	}

	rm.logger.WithFields(logrus.Fields{
		"room_id": roomID,
		"user_id": userID,
	}).Debug("User joined room")

	return nil
}

// LeaveRoom removes a user connection from a room.
func (rm *Manager) LeaveRoom(ctx context.Context, roomID, userID, connID string) error {
	now := time.Now()

	rm.connMu.Lock()
	delete(rm.connections, connID)
	stillConnected := false
	for _, conn := range rm.connections {
		if conn.RoomID == roomID && conn.UserID == userID {
			stillConnected = true
			break
		}
	}
	rm.connMu.Unlock()

	rm.roomsMu.Lock()
	if room, ok := rm.rooms[roomID]; ok {
		if !stillConnected {
			delete(room.Presence, userID)
		}
		room.UpdatedAt = now
		room.LastActivityTime = now
	}
	rm.roomsMu.Unlock()

	if stillConnected {
		return nil
	}

	msg := types.NewMessage("presence_leave", userID, roomID, map[string]interface{}{
		"user_id": userID,
	})
	if err := rm.pubsub.BroadcastToRoom(ctx, roomID, msg); err != nil {
		rm.logger.Errorf("Failed to broadcast leave: %v", err)
	}

	return nil
}

// BroadcastEvent sends an event to all members in a room.
func (rm *Manager) BroadcastEvent(ctx context.Context, msg *types.Message) error {
	if msg == nil {
		return fmt.Errorf("message required")
	}
	if err := rm.checkRateLimit(msg.Sender); err != nil {
		return err
	}

	now := time.Now()
	rm.roomsMu.Lock()
	room, exists := rm.rooms[msg.RoomID]
	if !exists {
		rm.roomsMu.Unlock()
		return fmt.Errorf("room not found")
	}
	msg.Sequence = room.IncrementSequence()
	room.UpdatedAt = now
	room.LastActivityTime = now
	rm.roomsMu.Unlock()

	if rm.cfg.EventLogEnabled {
		data, err := json.Marshal(msg.Payload)
		if err != nil {
			return fmt.Errorf("failed to encode event payload: %w", err)
		}
		rm.logEvent(msg.RoomID, types.Event{
			ID:        uuid.New().String(),
			Type:      msg.Type,
			Source:    msg.Sender,
			Data:      data,
			Timestamp: now,
			Sequence:  msg.Sequence,
		})
	}

	return rm.pubsub.BroadcastToRoom(ctx, msg.RoomID, msg)
}

// GetRoom retrieves a room.
func (rm *Manager) GetRoom(roomID string) (*types.Room, error) {
	rm.roomsMu.RLock()
	defer rm.roomsMu.RUnlock()

	room, exists := rm.rooms[roomID]
	if !exists {
		return nil, fmt.Errorf("room not found")
	}

	return room, nil
}

// GetPresence gets all presence info for a room.
func (rm *Manager) GetPresence(roomID string) map[string]*types.Presence {
	rm.roomsMu.RLock()
	defer rm.roomsMu.RUnlock()

	result := make(map[string]*types.Presence)
	room, ok := rm.rooms[roomID]
	if !ok {
		return result
	}
	for k, v := range room.Presence {
		copied := *v
		result[k] = &copied
	}
	return result
}

// UpdateState updates room state.
func (rm *Manager) UpdateState(ctx context.Context, roomID string, state map[string]interface{}) error {
	encoded, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to encode state: %w", err)
	}
	if rm.cfg.MaxStateSize > 0 && len(encoded) > rm.cfg.MaxStateSize {
		return fmt.Errorf("state exceeds max size of %d bytes", rm.cfg.MaxStateSize)
	}

	now := time.Now()
	rm.roomsMu.Lock()
	room, exists := rm.rooms[roomID]
	if !exists {
		rm.roomsMu.Unlock()
		return fmt.Errorf("room not found")
	}
	room.State = state
	room.Version++
	room.UpdatedAt = now
	room.LastActivityTime = now
	version := room.Version
	rm.roomsMu.Unlock()

	msg := types.NewMessage("state_update", rm.cfg.NodeID, roomID, map[string]interface{}{
		"version": version,
		"state":   state,
	})

	return rm.pubsub.BroadcastToRoom(ctx, roomID, msg)
}

// IsReady indicates if manager is ready.
func (rm *Manager) IsReady() bool {
	return rm.ready.Load()
}

func (rm *Manager) checkRateLimit(userID string) error {
	rm.rateLimitMu.Lock()
	defer rm.rateLimitMu.Unlock()

	rl, exists := rm.rateLimits[userID]
	now := time.Now()

	if !exists {
		rm.rateLimits[userID] = &types.RateLimit{
			UserID:      userID,
			Requests:    1,
			WindowStart: now,
		}
		return nil
	}

	elapsed := now.Sub(rl.WindowStart)
	if elapsed > rm.cfg.RateLimitWindow {
		rl.WindowStart = now
		rl.Requests = 1
		return nil
	}

	rl.Requests++
	if rl.Requests > rm.cfg.RateLimitRequests {
		return fmt.Errorf("rate limit exceeded")
	}

	return nil
}

func (rm *Manager) logEvent(roomID string, event types.Event) {
	rm.eventLogMu.Lock()
	defer rm.eventLogMu.Unlock()

	rm.eventLog[roomID] = append(rm.eventLog[roomID], event)
}

func (rm *Manager) cleanupInactiveRooms() {
	ticker := time.NewTicker(rm.cfg.RoomCleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			rm.roomsMu.Lock()
			now := time.Now()
			for roomID, room := range rm.rooms {
				if len(room.Presence) == 0 && now.Sub(room.LastActivityTime) > rm.cfg.RoomMaxInactivity {
					delete(rm.rooms, roomID)
					rm.logger.WithField("room_id", roomID).Debug("Cleaned up inactive room")
				}
			}
			rm.roomsMu.Unlock()
		}
	}
}

func (rm *Manager) syncPresence() {
	ticker := time.NewTicker(rm.cfg.PresenceUpdateRate)
	defer ticker.Stop()

	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			// Periodic presence sync hook for multi-node deployments.
		}
	}
}

func (rm *Manager) pruneRateLimits() {
	ticker := time.NewTicker(rm.cfg.RateLimitWindow)
	defer ticker.Stop()

	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			rm.rateLimitMu.Lock()
			now := time.Now()
			for userID, rl := range rm.rateLimits {
				if now.Sub(rl.WindowStart) > rm.cfg.RateLimitWindow {
					delete(rm.rateLimits, userID)
				}
			}
			rm.rateLimitMu.Unlock()
		}
	}
}

// Close gracefully shuts down the manager.
func (rm *Manager) Close() error {
	rm.cancel()
	rm.ready.Store(false)
	return nil
}
