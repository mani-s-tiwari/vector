//go:build grpc
// +build grpc

package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"

	"github.com/mani-s-tiwari/vector/internal/config"
	"github.com/mani-s-tiwari/vector/internal/rooms"
	"github.com/mani-s-tiwari/vector/internal/types"
	pb "github.com/mani-s-tiwari/vector/pkg/pb"
)

// Server implements gRPC service for inter-node communication
type Server struct {
	pb.UnimplementedNodeServiceServer
	cfg         *config.Config
	logger      *logrus.Logger
	roomManager *rooms.Manager
	nodes       map[string]*types.Node
	nodesMu     sync.RWMutex
	ctx         context.Context
	cancel      context.CancelFunc
}

// NewServer creates a new RPC server
func NewServer(cfg *config.Config, logger *logrus.Logger, rm *rooms.Manager) *Server {
	ctx, cancel := context.WithCancel(context.Background())

	server := &Server{
		cfg:         cfg,
		logger:      logger,
		roomManager: rm,
		nodes:       make(map[string]*types.Node),
		ctx:         ctx,
		cancel:      cancel,
	}

	// Start node health checker
	go server.checkNodeHealth()

	return server
}

// SyncPresence synchronizes presence info from another node
func (s *Server) SyncPresence(ctx context.Context, req *pb.SyncPresenceRequest) (*pb.SyncPresenceResponse, error) {
	roomID := req.RoomId

	presence := s.roomManager.GetPresence(roomID)

	// Update presence for users from remote node
	for _, remotePresence := range req.Presence {
		if _, exists := presence[remotePresence.UserId]; !exists {
			// User not on this node, add it
			p := types.NewPresence(remotePresence.UserId, roomID, remotePresence.Status)
			p.LastSeen = remotePresence.LastSeen
			p.Metadata = make(map[string]interface{})
			for k, v := range remotePresence.Metadata {
				p.Metadata[k] = v
			}
		}
	}

	return &pb.SyncPresenceResponse{
		Success: true,
	}, nil
}

// SyncState synchronizes room state across nodes
func (s *Server) SyncState(ctx context.Context, req *pb.SyncStateRequest) (*pb.SyncStateResponse, error) {
	roomID := req.RoomId

	room, err := s.roomManager.GetRoom(roomID)
	if err != nil {
		return &pb.SyncStateResponse{
			Success: false,
			Error:   err.Error(),
		}, nil
	}

	// Check version for eventual consistency
	if req.Version < room.Version {
		// Stale update, reject
		return &pb.SyncStateResponse{
			Success:        false,
			Error:          "stale update",
			CurrentVersion: room.Version,
		}, nil
	}

	// Parse and merge state
	var state map[string]interface{}
	if err := json.Unmarshal(req.State, &state); err != nil {
		return &pb.SyncStateResponse{
			Success: false,
			Error:   fmt.Sprintf("failed to parse state: %v", err),
		}, nil
	}

	// Simple merge: remote state takes precedence
	for k, v := range state {
		room.State[k] = v
	}

	room.Version = req.Version + 1
	room.UpdatedAt = time.Now()

	return &pb.SyncStateResponse{
		Success:        true,
		CurrentVersion: room.Version,
	}, nil
}

// GetRoomState retrieves the current state of a room
func (s *Server) GetRoomState(ctx context.Context, req *pb.GetRoomStateRequest) (*pb.GetRoomStateResponse, error) {
	room, err := s.roomManager.GetRoom(req.RoomId)
	if err != nil {
		return nil, err
	}

	stateJSON, err := json.Marshal(room.State)
	if err != nil {
		return nil, err
	}

	return &pb.GetRoomStateResponse{
		State:     stateJSON,
		Version:   room.Version,
		Timestamp: room.UpdatedAt.UnixMilli(),
	}, nil
}

// Heartbeat handles node health checks
func (s *Server) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	node := &types.Node{
		ID:       req.NodeId,
		Address:  req.Address,
		Port:     int(req.Port),
		GRPCPort: int(req.GrpcPort),
		Status:   "healthy",
		LastSeen: time.Now(),
		Capacity: int(req.MaxConnections),
		Current:  int(req.CurrentConnections),
	}

	s.nodesMu.Lock()
	s.nodes[req.NodeId] = node
	s.nodesMu.Unlock()

	s.logger.WithFields(logrus.Fields{
		"node_id":         req.NodeId,
		"connections":     req.CurrentConnections,
		"max_connections": req.MaxConnections,
	}).Debug("Heartbeat received")

	// Return cluster info
	s.nodesMu.RLock()
	var cluster []*pb.NodeInfo
	for _, n := range s.nodes {
		cluster = append(cluster, &pb.NodeInfo{
			NodeId:        n.ID,
			Address:       n.Address,
			Port:          int32(n.Port),
			GrpcPort:      int32(n.GRPCPort),
			Status:        n.Status,
			Connections:   int32(n.Current),
			LastHeartbeat: n.LastSeen.Unix(),
		})
	}
	s.nodesMu.RUnlock()

	return &pb.HeartbeatResponse{
		Healthy: true,
		Cluster: cluster,
	}, nil
}

// TransferRoom transfers room ownership to another node (for rebalancing)
func (s *Server) TransferRoom(ctx context.Context, req *pb.TransferRoomRequest) (*pb.TransferRoomResponse, error) {
	roomID := req.RoomId

	room, err := s.roomManager.GetRoom(roomID)
	if err != nil {
		return &pb.TransferRoomResponse{
			Accepted: false,
			Error:    err.Error(),
		}, nil
	}

	// Parse state
	var state map[string]interface{}
	if err := json.Unmarshal(req.State, &state); err != nil {
		return &pb.TransferRoomResponse{
			Accepted: false,
			Error:    fmt.Sprintf("failed to parse state: %v", err),
		}, nil
	}

	room.State = state
	room.Version = req.Version
	room.OwnerNodeID = s.cfg.NodeID
	room.UpdatedAt = time.Now()

	s.logger.WithFields(logrus.Fields{
		"room_id":   roomID,
		"from_node": req.RoomId,
		"to_node":   s.cfg.NodeID,
	}).Info("Room transferred")

	return &pb.TransferRoomResponse{
		Accepted: true,
	}, nil
}

// Helper methods

func (s *Server) ConnectToNode(nodeID, address string, port int) (*grpc.ClientConn, error) {
	conn, err := grpc.Dial(
		fmt.Sprintf("%s:%d", address, port),
		grpc.WithInsecure(),
		grpc.WithTimeout(5*time.Second),
	)
	return conn, err
}

func (s *Server) checkNodeHealth() {
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return

		case <-ticker.C:
			s.nodesMu.Lock()
			now := time.Now()
			for nodeID, node := range s.nodes {
				elapsed := now.Sub(node.LastSeen)
				if elapsed > s.cfg.HeartbeatTimeout {
					s.logger.WithField("node_id", nodeID).Warn("Node marked as unhealthy")
					node.Status = "unhealthy"
				}
			}
			s.nodesMu.Unlock()
		}
	}
}

// GetClusterNodes returns all known nodes
func (s *Server) GetClusterNodes() map[string]*types.Node {
	s.nodesMu.RLock()
	defer s.nodesMu.RUnlock()

	result := make(map[string]*types.Node)
	for k, v := range s.nodes {
		result[k] = v
	}
	return result
}

// Close gracefully closes the RPC server
func (s *Server) Close() {
	s.cancel()
}
