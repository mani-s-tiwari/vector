package rooms

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/pubsub"
)

func TestJoinRoomCreatesRoomAndTracksPresence(t *testing.T) {
	manager, ps := newTestManager(t, testConfig())
	defer manager.Close()
	defer ps.Close()

	ctx := context.Background()
	if err := manager.JoinRoom(ctx, "room-1", "user-1", "conn-1"); err != nil {
		t.Fatalf("JoinRoom() error = %v", err)
	}

	room, err := manager.GetRoom("room-1")
	if err != nil {
		t.Fatalf("GetRoom() error = %v", err)
	}
	if room.ID != "room-1" {
		t.Fatalf("room ID = %q, want room-1", room.ID)
	}

	presence := manager.GetPresence("room-1")
	if len(presence) != 1 {
		t.Fatalf("presence count = %d, want 1", len(presence))
	}
	if presence["user-1"] == nil || presence["user-1"].Status != "online" {
		t.Fatalf("presence for user-1 not recorded correctly: %#v", presence["user-1"])
	}

	if err := manager.JoinRoom(ctx, "room-1", "user-2", "conn-2"); err == nil {
		t.Fatal("JoinRoom() with full room error = nil, want error")
	}

	if err := manager.LeaveRoom(ctx, "room-1", "user-1", "conn-1"); err != nil {
		t.Fatalf("LeaveRoom() error = %v", err)
	}
	if got := len(manager.GetPresence("room-1")); got != 0 {
		t.Fatalf("presence count after leave = %d, want 0", got)
	}
}

func TestLeaveRoomKeepsPresenceForOtherUserConnections(t *testing.T) {
	manager, ps := newTestManager(t, testConfig())
	defer manager.Close()
	defer ps.Close()

	ctx := context.Background()
	if err := manager.JoinRoom(ctx, "room-1", "user-1", "conn-1"); err != nil {
		t.Fatalf("JoinRoom() first connection error = %v", err)
	}
	if err := manager.JoinRoom(ctx, "room-1", "user-1", "conn-2"); err != nil {
		t.Fatalf("JoinRoom() second connection error = %v", err)
	}

	if err := manager.LeaveRoom(ctx, "room-1", "user-1", "conn-1"); err != nil {
		t.Fatalf("LeaveRoom() first connection error = %v", err)
	}
	if got := len(manager.GetPresence("room-1")); got != 1 {
		t.Fatalf("presence count after one tab leaves = %d, want 1", got)
	}

	if err := manager.LeaveRoom(ctx, "room-1", "user-1", "conn-2"); err != nil {
		t.Fatalf("LeaveRoom() second connection error = %v", err)
	}
	if got := len(manager.GetPresence("room-1")); got != 0 {
		t.Fatalf("presence count after all tabs leave = %d, want 0", got)
	}
}

func TestUpdateStateRejectsOversizedPayload(t *testing.T) {
	cfg := testConfig()
	cfg.MaxStateSize = 16
	manager, ps := newTestManager(t, cfg)
	defer manager.Close()
	defer ps.Close()

	ctx := context.Background()
	if err := manager.JoinRoom(ctx, "room-1", "user-1", "conn-1"); err != nil {
		t.Fatalf("JoinRoom() error = %v", err)
	}

	err := manager.UpdateState(ctx, "room-1", map[string]interface{}{
		"text": strings.Repeat("x", 64),
	})
	if err == nil {
		t.Fatal("UpdateState() error = nil, want oversized state error")
	}
}

func newTestManager(t *testing.T, cfg *config.Config) (*Manager, pubsub.Manager) {
	t.Helper()

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	ps, err := pubsub.NewMemoryManager(logger)
	if err != nil {
		t.Fatalf("NewMemoryManager() error = %v", err)
	}

	return NewManager(cfg, logger, ps), ps
}

func testConfig() *config.Config {
	return &config.Config{
		NodeID:              "node-test",
		MaxRoomSize:         1,
		MaxConcurrentRooms:  10,
		MaxStateSize:        1024,
		RateLimitRequests:   100,
		RateLimitWindow:     time.Second,
		RoomCleanupInterval: time.Hour,
		RoomMaxInactivity:   time.Hour,
		PresenceUpdateRate:  time.Hour,
	}
}
