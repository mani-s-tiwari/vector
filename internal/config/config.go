package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Config struct {
	// Server
	Port        int
	GRPCPort    int
	Environment string
	NodeID      string

	// Logging
	LogLevel string

	// WebSocket
	ReadBufferSize  int
	WriteBufferSize int
	ReadDeadline    time.Duration
	WriteDeadline   time.Duration
	AllowedOrigins  []string

	// Redis
	RedisAddr     string
	RedisDB       int
	RedisPassword string

	// NATS
	NATSServers []string

	// Pub/Sub
	PubSubType string // "redis", "nats", or "memory"

	// Rooms
	MaxRoomSize         int
	RoomCleanupInterval time.Duration
	RoomMaxInactivity   time.Duration
	PresenceUpdateRate  time.Duration

	// Rate limiting
	RateLimitRequests int
	RateLimitWindow   time.Duration

	// Matchmaking
	MatchmakingTimeout   time.Duration
	MatchmakingBatchSize int

	// State sync
	StateSyncInterval time.Duration
	MaxStateSize      int

	// Event logging
	EventLogEnabled   bool
	EventLogRetention time.Duration

	// Clustering
	NodeName          string
	ClusterSeeds      []string
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration

	// Performance
	MaxConnections     int
	MaxConcurrentRooms int
	EventBatchSize     int
	EventBatchTimeout  time.Duration
}

func LoadConfig() *Config {
	env := getEnv("ENVIRONMENT", "development")
	cfg := &Config{
		Port:                 getEnvInt("PORT", 8080),
		GRPCPort:             getEnvInt("GRPC_PORT", 50051),
		Environment:          env,
		NodeID:               getEnv("NODE_ID", generateNodeID()),
		LogLevel:             getEnv("LOG_LEVEL", "info"),
		RedisAddr:            getEnv("REDIS_ADDR", "localhost:6379"),
		RedisDB:              getEnvInt("REDIS_DB", 0),
		RedisPassword:        getEnv("REDIS_PASSWORD", ""),
		NATSServers:          parseCSV(getEnv("NATS_SERVERS", "nats://localhost:4222")),
		PubSubType:           getEnv("PUBSUB_TYPE", "redis"),
		ReadBufferSize:       getEnvInt("WS_READ_BUFFER_SIZE", 1024),
		WriteBufferSize:      getEnvInt("WS_WRITE_BUFFER_SIZE", 1024),
		ReadDeadline:         time.Duration(getEnvInt("WS_READ_DEADLINE_SECS", 60)) * time.Second,
		WriteDeadline:        time.Duration(getEnvInt("WS_WRITE_DEADLINE_SECS", 60)) * time.Second,
		AllowedOrigins:       parseCSV(getEnv("ALLOWED_ORIGINS", defaultAllowedOrigins(env))),
		MaxRoomSize:          getEnvInt("MAX_ROOM_SIZE", 1000),
		RoomCleanupInterval:  5 * time.Minute,
		RoomMaxInactivity:    30 * time.Minute,
		PresenceUpdateRate:   5 * time.Second,
		RateLimitRequests:    getEnvInt("RATE_LIMIT_REQUESTS", 100),
		RateLimitWindow:      time.Duration(getEnvInt("RATE_LIMIT_WINDOW_SECS", 60)) * time.Second,
		MatchmakingTimeout:   30 * time.Second,
		MatchmakingBatchSize: 10,
		StateSyncInterval:    1 * time.Second,
		MaxStateSize:         1024 * 1024, // 1MB
		EventLogEnabled:      getEnvBool("EVENT_LOG_ENABLED", false),
		EventLogRetention:    24 * time.Hour,
		HeartbeatInterval:    10 * time.Second,
		HeartbeatTimeout:     30 * time.Second,
		MaxConnections:       getEnvInt("MAX_CONNECTIONS", 10000),
		MaxConcurrentRooms:   getEnvInt("MAX_CONCURRENT_ROOMS", 1000),
		EventBatchSize:       getEnvInt("EVENT_BATCH_SIZE", 100),
		EventBatchTimeout:    100 * time.Millisecond,
	}
	return cfg
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func getEnvBool(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		return value == "true" || value == "1" || value == "yes"
	}
	return defaultValue
}

func parseCSV(input string) []string {
	parts := strings.Split(input, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value != "" {
			values = append(values, value)
		}
	}
	return values
}

func generateNodeID() string {
	return "node-" + uuid.New().String()
}

func defaultAllowedOrigins(env string) string {
	if env == "production" {
		return ""
	}
	return "*"
}

func (cfg *Config) IsOriginAllowed(origin string) bool {
	if origin == "" {
		return true
	}
	for _, allowed := range cfg.AllowedOrigins {
		if allowed == "*" || allowed == origin {
			return true
		}
	}
	return false
}
