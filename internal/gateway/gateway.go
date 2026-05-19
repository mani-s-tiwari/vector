package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/pubsub"
	"github.com/mani-s-tiwari/vector/internal/rooms"
	"github.com/mani-s-tiwari/vector/internal/types"
)

// Gateway handles WebSocket connections
type Gateway struct {
	cfg         *config.Config
	logger      *logrus.Logger
	roomManager *rooms.Manager
	pubsub      pubsub.Manager
	clients     map[string]*Client // connID -> client
	clientsMu   sync.RWMutex
	upgrader    websocket.Upgrader
	ctx         context.Context
	cancel      context.CancelFunc
}

// Client represents a connected WebSocket client
type Client struct {
	ID        string
	UserID    string
	RoomID    string
	RoomSub   pubsub.Subscription
	Conn      *websocket.Conn
	Send      chan []byte
	Ctx       context.Context
	Cancel    context.CancelFunc
	Gateway   *Gateway
	Connected time.Time
}

// Message formats for the wire protocol
type ClientMessage struct {
	Type    string                 `json:"type"`
	RoomID  string                 `json:"room_id,omitempty"`
	UserID  string                 `json:"user_id,omitempty"`
	Payload map[string]interface{} `json:"payload,omitempty"`
}

// NewGateway creates a WebSocket gateway
func NewGateway(cfg *config.Config, logger *logrus.Logger, rm *rooms.Manager, ps pubsub.Manager) *Gateway {
	ctx, cancel := context.WithCancel(context.Background())

	gateway := &Gateway{
		cfg:         cfg,
		logger:      logger,
		roomManager: rm,
		pubsub:      ps,
		clients:     make(map[string]*Client),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  cfg.ReadBufferSize,
			WriteBufferSize: cfg.WriteBufferSize,
			CheckOrigin: func(r *http.Request) bool {
				return cfg.IsOriginAllowed(r.Header.Get("Origin"))
			},
		},
		ctx:    ctx,
		cancel: cancel,
	}

	// Start client manager
	go gateway.manageClients()

	return gateway
}

// HandleWebSocket handles incoming WebSocket connections
func (gw *Gateway) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	gw.clientsMu.RLock()
	atCapacity := gw.cfg.MaxConnections > 0 && len(gw.clients) >= gw.cfg.MaxConnections
	gw.clientsMu.RUnlock()
	if atCapacity {
		http.Error(w, "maximum connections reached", http.StatusServiceUnavailable)
		return
	}

	conn, err := gw.upgrader.Upgrade(w, r, nil)
	if err != nil {
		gw.logger.Errorf("WebSocket upgrade error: %v", err)
		return
	}

	connID := uuid.New().String()
	userID := r.URL.Query().Get("user_id")
	if userID == "" {
		userID = uuid.New().String()
	}

	client := &Client{
		ID:        connID,
		UserID:    userID,
		Conn:      conn,
		Send:      make(chan []byte, 256),
		Gateway:   gw,
		Connected: time.Now(),
	}

	conn.SetReadLimit(int64(gw.cfg.MaxStateSize))
	client.Ctx, client.Cancel = context.WithCancel(gw.ctx)

	gw.clientsMu.Lock()
	gw.clients[connID] = client
	gw.clientsMu.Unlock()

	gw.logger.WithFields(logrus.Fields{
		"client_id": connID,
		"user_id":   userID,
	}).Debug("New WebSocket connection")

	// Start goroutines for reading and writing
	go client.readPump()
	go client.writePump()
}

// Client message handling
func (c *Client) readPump() {
	defer func() {
		if c.RoomID != "" {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := c.leaveCurrentRoom(shutdownCtx); err != nil {
				c.Gateway.logger.Errorf("Error leaving room during cleanup: %v", err)
			}
			cancel()
		}
		c.Cancel()
		c.Gateway.clientsMu.Lock()
		delete(c.Gateway.clients, c.ID)
		c.Gateway.clientsMu.Unlock()
		c.Conn.Close()
	}()

	c.Conn.SetReadDeadline(time.Now().Add(c.Gateway.cfg.ReadDeadline))
	c.Conn.SetPongHandler(func(string) error {
		c.Conn.SetReadDeadline(time.Now().Add(c.Gateway.cfg.ReadDeadline))
		return nil
	})

	for {
		select {
		case <-c.Ctx.Done():
			return
		default:
		}

		var msg ClientMessage
		err := c.Conn.ReadJSON(&msg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				c.Gateway.logger.Errorf("WebSocket error: %v", err)
			}
			return
		}

		if err := c.handleMessage(msg); err != nil {
			c.Gateway.logger.Errorf("Failed to handle message: %v", err)
			c.sendError(msg.Type, err.Error())
		}
	}
}

func (c *Client) writePump() {
	pingInterval := c.Gateway.cfg.ReadDeadline * 9 / 10
	if pingInterval <= 0 {
		pingInterval = 54 * time.Second
	}
	ticker := time.NewTicker(pingInterval)
	defer func() {
		ticker.Stop()
		c.Conn.Close()
	}()

	for {
		select {
		case <-c.Ctx.Done():
			return

		case message, ok := <-c.Send:
			c.Conn.SetWriteDeadline(time.Now().Add(c.Gateway.cfg.WriteDeadline))

			if !ok {
				c.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := c.Conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			w.Write(message)

			// Add queued messages to current websocket message
			n := len(c.Send)
			for i := 0; i < n; i++ {
				w.Write([]byte{'\n'})
				w.Write(<-c.Send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.Conn.SetWriteDeadline(time.Now().Add(c.Gateway.cfg.WriteDeadline))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *Client) handleMessage(msg ClientMessage) error {
	switch msg.Type {
	case "join":
		return c.handleJoin(msg)
	case "leave":
		return c.handleLeave(msg)
	case "message":
		return c.handleRoomMessage(msg)
	case "state":
		return c.handleStateUpdate(msg)
	case "presence":
		return c.handlePresenceUpdate(msg)
	case "ping":
		return c.handlePing(msg)
	default:
		return fmt.Errorf("unknown message type: %s", msg.Type)
	}
}

func (c *Client) handleJoin(msg ClientMessage) error {
	roomID := msg.RoomID
	if roomID == "" {
		return fmt.Errorf("room_id required")
	}
	if c.RoomID == roomID {
		return c.sendJSON(map[string]interface{}{
			"type":    "joined",
			"room_id": roomID,
			"user_id": c.UserID,
		})
	}

	// If already in a room, leave it first
	if c.RoomID != "" {
		if err := c.leaveCurrentRoom(c.Ctx); err != nil {
			c.Gateway.logger.Errorf("Error leaving previous room: %v", err)
		}
	}

	// Join the room
	if err := c.Gateway.roomManager.JoinRoom(c.Ctx, roomID, c.UserID, c.ID); err != nil {
		return fmt.Errorf("failed to join room: %w", err)
	}

	// Subscribe to room events
	sub, err := c.Gateway.pubsub.Subscribe(c.Ctx, fmt.Sprintf("room:%s", roomID), c.handleRoomEvent)
	if err != nil {
		_ = c.Gateway.roomManager.LeaveRoom(c.Ctx, roomID, c.UserID, c.ID)
		return fmt.Errorf("failed to subscribe to room: %w", err)
	}
	c.RoomID = roomID
	c.RoomSub = sub

	// Send acknowledgment
	return c.sendJSON(map[string]interface{}{
		"type":    "joined",
		"room_id": roomID,
		"user_id": c.UserID,
	})
}

func (c *Client) handleLeave(msg ClientMessage) error {
	if c.RoomID == "" {
		return fmt.Errorf("not in a room")
	}
	return c.leaveCurrentRoom(c.Ctx)
}

func (c *Client) handleRoomMessage(msg ClientMessage) error {
	if c.RoomID == "" {
		return fmt.Errorf("not in a room")
	}

	eventMsg := types.NewMessage("event", c.UserID, c.RoomID, msg.Payload)

	if err := c.Gateway.roomManager.BroadcastEvent(c.Ctx, eventMsg); err != nil {
		return fmt.Errorf("failed to broadcast: %w", err)
	}

	return nil
}

func (c *Client) handleStateUpdate(msg ClientMessage) error {
	if c.RoomID == "" {
		return fmt.Errorf("not in a room")
	}

	return c.Gateway.roomManager.UpdateState(c.Ctx, c.RoomID, msg.Payload)
}

func (c *Client) handlePresenceUpdate(msg ClientMessage) error {
	// Handler for presence updates
	return nil
}

func (c *Client) handlePing(msg ClientMessage) error {
	return c.sendJSON(map[string]interface{}{
		"type":      "pong",
		"timestamp": time.Now().UnixMilli(),
	})
}

func (c *Client) handleRoomEvent(msg *types.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	select {
	case c.Send <- data:
		return nil
	case <-c.Ctx.Done():
		return c.Ctx.Err()
	default:
		return fmt.Errorf("client send buffer full")
	}
}

func (c *Client) leaveCurrentRoom(ctx context.Context) error {
	roomID := c.RoomID
	if roomID == "" {
		return nil
	}

	c.RoomID = ""
	var unsubscribeErr error
	if c.RoomSub != nil {
		unsubscribeErr = c.RoomSub.Unsubscribe(ctx)
		c.RoomSub = nil
	}

	if err := c.Gateway.roomManager.LeaveRoom(ctx, roomID, c.UserID, c.ID); err != nil {
		return fmt.Errorf("failed to leave room: %w", err)
	}
	if unsubscribeErr != nil {
		return fmt.Errorf("failed to unsubscribe: %w", unsubscribeErr)
	}

	return c.sendJSON(map[string]interface{}{
		"type":    "left",
		"room_id": roomID,
		"user_id": c.UserID,
	})
}

func (c *Client) sendError(messageType string, errMsg string) {
	_ = c.sendJSON(map[string]interface{}{
		"type":         "error",
		"message_type": messageType,
		"error":        errMsg,
	})
}

func (c *Client) sendJSON(value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case c.Send <- data:
		return nil
	case <-c.Ctx.Done():
		return c.Ctx.Err()
	case <-timer.C:
		return fmt.Errorf("send buffer full")
	}
}

func (gw *Gateway) manageClients() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-gw.ctx.Done():
			return

		case <-ticker.C:
			gw.clientsMu.RLock()
			count := len(gw.clients)
			gw.clientsMu.RUnlock()

			gw.logger.WithField("active_clients", count).Debug("Client status")
		}
	}
}

// Close gracefully closes the gateway
func (gw *Gateway) Close() {
	gw.cancel()

	gw.clientsMu.Lock()
	for _, client := range gw.clients {
		client.Cancel()
	}
	gw.clientsMu.Unlock()

	gw.logger.Info("Gateway closed")
}
