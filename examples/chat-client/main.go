package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type Message struct {
	Type    string                 `json:"type"`
	RoomID  string                 `json:"room_id,omitempty"`
	UserID  string                 `json:"user_id,omitempty"`
	Payload map[string]interface{} `json:"payload,omitempty"`
}

type ChatMessage struct {
	User    string `json:"user"`
	Content string `json:"content"`
	Time    int64  `json:"time"`
}

func main() {
	serverAddr := flag.String("server", "ws://localhost:8080/ws", "WebSocket server address")
	userID := flag.String("user", "user-"+fmt.Sprintf("%d", time.Now().Unix()), "User ID")
	roomID := flag.String("room", "chat-room-1", "Room ID to join")
	flag.Parse()

	addr := *serverAddr + "?user_id=" + *userID
	log.Printf("Connecting to %s...", addr)

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	ws, _, err := dialer.Dial(addr, nil)
	if err != nil {
		log.Fatal("Failed to connect:", err)
	}
	defer ws.Close()

	log.Printf("Connected as %s", *userID)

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

	// Handle input
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sigChan:
			log.Println("Leaving room...")
			leaveMsg := Message{
				Type:   "leave",
				RoomID: *roomID,
			}
			ws.WriteJSON(leaveMsg)
			return

		case <-ticker.C:
			// Send a message every 5 seconds
			chatMsg := ChatMessage{
				User:    *userID,
				Content: fmt.Sprintf("Hello from %s at %s", *userID, time.Now().Format(time.RFC3339)),
				Time:    time.Now().UnixMilli(),
			}

			msg := Message{
				Type:    "message",
				RoomID:  *roomID,
				UserID:  *userID,
				Payload: make(map[string]interface{}),
			}

			data, _ := json.Marshal(chatMsg)
			err := json.Unmarshal(data, &msg.Payload)
			if err == nil {
				if err := ws.WriteJSON(msg); err != nil {
					log.Println("Failed to send message:", err)
					return
				}
				log.Printf("Sent message: %s", chatMsg.Content)
			}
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
			if content, ok := msg.Payload["content"].(string); ok {
				user, _ := msg.Payload["user"].(string)
				log.Printf("[%s]: %s", user, content)
			}
		case "joined":
			log.Printf("Successfully joined room: %s", msg.RoomID)
		case "pong":
			log.Println("Pong received")
		default:
			log.Printf("Received: %v", msg)
		}
	}
}
