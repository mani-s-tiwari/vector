package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/gateway"
	"github.com/mani-s-tiwari/vector/internal/pubsub"
	"github.com/mani-s-tiwari/vector/internal/rooms"
)

func main() {
	cfg := config.LoadConfig()
	logger := setupLogger(cfg)

	logger.WithFields(logrus.Fields{
		"node_id": cfg.NodeID,
		"port":    cfg.Port,
		"env":     cfg.Environment,
	}).Info("Starting Vector realtime backend")

	// Initialize pub/sub
	pubsubManager, err := pubsub.NewManager(cfg, logger)
	if err != nil {
		logger.Fatalf("Failed to initialize pub/sub: %v", err)
	}

	// Initialize room manager
	roomManager := rooms.NewManager(cfg, logger, pubsubManager)

	// Initialize WebSocket gateway
	wsGateway := gateway.NewGateway(cfg, logger, roomManager, pubsubManager)

	// Setup HTTP handlers
	http.HandleFunc("/ws", wsGateway.HandleWebSocket)
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/metrics", promhttp.Handler().ServeHTTP)
	http.HandleFunc("/ready", readinessHandler(roomManager, pubsubManager))

	// Start HTTP server
	httpServer := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Infof("Starting WebSocket server on port %d", cfg.Port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Errorf("HTTP server error: %v", err)
		}
	}()

	// Graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	<-sigChan
	logger.Info("Shutting down gracefully...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	wsGateway.Close()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Errorf("HTTP shutdown error: %v", err)
	}
	if err := roomManager.Close(); err != nil {
		logger.Errorf("Room manager shutdown error: %v", err)
	}
	if err := pubsubManager.Close(); err != nil {
		logger.Errorf("Pub/sub shutdown error: %v", err)
	}

	logger.Info("Server stopped")
}

func setupLogger(cfg *config.Config) *logrus.Logger {
	logger := logrus.New()
	if cfg.LogLevel == "debug" {
		logger.SetLevel(logrus.DebugLevel)
	} else {
		logger.SetLevel(logrus.InfoLevel)
	}
	logger.SetFormatter(&logrus.JSONFormatter{})
	return logger
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`))
}

func readinessHandler(rm *rooms.Manager, ps pubsub.Manager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if rm.IsReady() && ps.IsReady() {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"ready":true}`))
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"ready":false}`))
		}
	}
}
