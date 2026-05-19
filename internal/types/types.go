package types

import (
	"time"

	"github.com/google/uuid"
)

// Message represents a message event in the system
type Message struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	Sender    string                 `json:"sender"`
	RoomID    string                 `json:"room_id"`
	Payload   map[string]interface{} `json:"payload"`
	Timestamp int64                  `json:"timestamp"`
	Sequence  uint64                 `json:"sequence"`
}

// Presence represents a user's presence in a room
type Presence struct {
	UserID    string            `json:"user_id"`
	RoomID    string            `json:"room_id"`
	Status    string            `json:"status"` // online, away, busy, offline
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
	LastSeen  int64             `json:"last_seen"`
	NodeID    string            `json:"node_id"`
}

// Room represents a room/channel
type Room struct {
	ID                 string
	Name               string
	MaxSize            int
	CreatedAt          time.Time
	UpdatedAt          time.Time
	OwnerNodeID        string // sticky session
	Presence           map[string]*Presence
	State              map[string]interface{}
	Version            uint64
	messageSequence    uint64
	LastActivityTime   time.Time
	IsPrivate          bool
	Metadata           map[string]interface{}
}

// Connection represents a WebSocket connection
type Connection struct {
	ID        string
	UserID    string
	RoomID    string
	NodeID    string
	ConnectedAt time.Time
	LastHeartbeat time.Time
	ClientVersion string
	Metadata  map[string]interface{}
}

// Event represents an event in the system
type Event struct {
	ID         string
	Type       string
	Source     string
	Data       []byte
	Timestamp  time.Time
	Sequence   uint64
}

// MatchmakingRequest represents a matchmaking request
type MatchmakingRequest struct {
	ID        string
	UserID    string
	Skill     int
	Timestamp time.Time
	Metadata  map[string]interface{}
}

// StateSnapshot represents a snapshot of room state for recovery
type StateSnapshot struct {
	RoomID    string
	Version   uint64
	State     map[string]interface{}
	Timestamp time.Time
	Events    []Event
}

// RateLimit tracks rate limiting info per user
type RateLimit struct {
	UserID      string
	Requests    int
	WindowStart time.Time
}

// Node represents a cluster node
type Node struct {
	ID        string
	Address   string
	Port      int
	GRPCPort  int
	Status    string // healthy, unhealthy, dead
	LastSeen  time.Time
	Version   string
	Capacity  int
	Current   int
}

// DistributedState represents state owned by a specific node
type DistributedState struct {
	RoomID    string
	OwnerID   string
	State     map[string]interface{}
	Version   uint64
	Checksum  string
	Timestamp time.Time
}

// NewMessage creates a new message
func NewMessage(msgType string, sender string, roomID string, payload map[string]interface{}) *Message {
	return &Message{
		ID:        uuid.New().String(),
		Type:      msgType,
		Sender:    sender,
		RoomID:    roomID,
		Payload:   payload,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewPresence creates new presence info
func NewPresence(userID, roomID, status string) *Presence {
	return &Presence{
		UserID:   userID,
		RoomID:   roomID,
		Status:   status,
		Metadata: make(map[string]interface{}),
		LastSeen: time.Now().UnixMilli(),
	}
}

// NewRoom creates a new room
func NewRoom(id, name string, maxSize int) *Room {
	return &Room{
		ID:               id,
		Name:             name,
		MaxSize:          maxSize,
		CreatedAt:        time.Now(),
		UpdatedAt:        time.Now(),
		Presence:         make(map[string]*Presence),
		State:            make(map[string]interface{}),
		Version:          0,
		LastActivityTime: time.Now(),
		IsPrivate:        false,
		Metadata:         make(map[string]interface{}),
	}
}

// IncrementSequence increments the message sequence
func (r *Room) IncrementSequence() uint64 {
	r.messageSequence++
	return r.messageSequence
}
