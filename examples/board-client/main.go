package main

import (
	"encoding/json"
	"flag"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type Message struct {
	Type    string                 `json:"type"`
	RoomID  string                 `json:"room_id,omitempty"`
	UserID  string                 `json:"user_id,omitempty"`
	Payload map[string]interface{} `json:"payload,omitempty"`
}

type DrawEvent struct {
	UserID    string  `json:"user_id"`
	X         float64 `json:"x"`
	Y         float64 `json:"y"`
	Color     string  `json:"color"`
	Size      int     `json:"size"`
	Timestamp int64   `json:"timestamp"`
}

func main() {
	serverAddr := flag.String("server", "ws://localhost:8080/ws", "WebSocket server address")
	userID := flag.String("user", "user-"+uuid.New().String()[:8], "User ID")
	roomID := flag.String("room", "board-1", "Room ID to join")
	flag.Parse()

	addr := *serverAddr + "?user_id=" + *userID
	log.Printf("Collaborative Board Client - Connecting to %s...", addr)

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	ws, _, err := dialer.Dial(addr, nil)
	if err != nil {
		log.Fatal("Failed to connect:", err)
	}
	defer ws.Close()

	log.Printf("Connected as %s to room %s", *userID, *roomID)

	// Send join message
	joinMsg := Message{
		Type:   "join",
		RoomID: *roomID,
		UserID: *userID,
	}
	if err := ws.WriteJSON(joinMsg); err != nil {
		log.Fatal("Failed to send join message:", err)
	}

	// Handle messages in goroutine
	go readMessages(ws)

	// Handle signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	colors := []string{"#FF0000", "#00FF00", "#0000FF", "#FFFF00", "#FF00FF", "#00FFFF"}
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	eventCount := 0

	for {
		select {
		case <-sigChan:
			log.Println("Leaving board...")
			leaveMsg := Message{
				Type:   "leave",
				RoomID: *roomID,
			}
			ws.WriteJSON(leaveMsg)
			log.Printf("Total events sent: %d", eventCount)
			return

		case <-ticker.C:
			// Generate random draw event
			drawEvent := DrawEvent{
				UserID:    *userID,
				X:         rand.Float64() * 800,
				Y:         rand.Float64() * 600,
				Color:     colors[rand.Intn(len(colors))],
				Size:      rand.Intn(15) + 2,
				Timestamp: time.Now().UnixMilli(),
			}

			msg := Message{
				Type:   "message",
				RoomID: *roomID,
				UserID: *userID,
			}

			// Marshal draw event to payload
			data, _ := json.Marshal(drawEvent)
			json.Unmarshal(data, &msg.Payload)

			if err := ws.WriteJSON(msg); err != nil {
				log.Println("Failed to send draw event:", err)
				return
			}

			eventCount++
			log.Printf("Drew at (%.0f, %.0f) with color %s", drawEvent.X, drawEvent.Y, drawEvent.Color)
		}
	}
}

func readMessages(ws *websocket.Conn) {
	for {
		var msg Message
		err := ws.ReadJSON(&msg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("WebSocket error: %v", err)
			}
			return
		}

		switch msg.Type {
		case "event":
			if x, ok := msg.Payload["x"].(float64); ok {
				if y, okY := msg.Payload["y"].(float64); okY {
					user, _ := msg.Payload["user_id"].(string)
					color, _ := msg.Payload["color"].(string)
					log.Printf("[%s] Drew at (%.0f, %.0f) - %s", user, x, y, color)
				}
			}
		case "joined":
			log.Printf("Successfully joined board: %s", msg.RoomID)
		default:
			// Silently ignore other message types for cleaner output
		}
	}
}
