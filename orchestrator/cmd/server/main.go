package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/edge-gpu-marketplace/proto/marketplace"
)

// OrchestratorServer implements marketplace.ComputeOrchestratorServer
type OrchestratorServer struct {
	marketplace.UnimplementedComputeOrchestratorServer
	redisClient *redis.Client
}

// NodeInfo stores node metadata and telemetry state in Redis
type NodeInfo struct {
	NodeID          string    `json:"node_id"`
	GPUModel        string    `json:"gpu_model"`
	TotalVRAMMB     int64     `json:"total_vram_mb"`
	BenchmarkScore  float64   `json:"benchmark_score"`
	PricePerMin     float64   `json:"price_per_min"`
	FreeVRAMMB      int64     `json:"free_vram_mb"`
	GPUUtilPercent  float64   `json:"gpu_util_percent"`
	TempCelsius     float64   `json:"temp_celsius"`
	Status          string    `json:"status"`
	LastHeartbeat   time.Time `json:"last_heartbeat"`
}

func (s *OrchestratorServer) StreamNodeEvents(stream marketplace.ComputeOrchestrator_StreamNodeEventsServer) error {
	ctx := stream.Context()
	var registeredNodeID string

	defer func() {
		if registeredNodeID != "" {
			log.Printf("[Orchestrator] Node stream closed for node_id: %s", registeredNodeID)
		}
	}()

	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			log.Printf("[Orchestrator] Error receiving message from stream: %v", err)
			return err
		}

		switch payload := msg.Payload.(type) {
		case *marketplace.NodeMessage_Registration:
			reg := payload.Registration
			registeredNodeID = reg.GetNodeId()
			log.Printf("[Node Registered] ID: %s | GPU: %s | VRAM: %d MB | Benchmark: %.2f | Price: $%.4f/min",
				reg.GetNodeId(), reg.GetGpuModel(), reg.GetTotalVramMb(), reg.GetBenchmarkScore(), reg.GetPricePerMin())

			// Fetch existing node info or initialize
			nodeData := NodeInfo{
				NodeID:         reg.GetNodeId(),
				GPUModel:       reg.GetGpuModel(),
				TotalVRAMMB:    reg.GetTotalVramMb(),
				BenchmarkScore: reg.GetBenchmarkScore(),
				PricePerMin:    reg.GetPricePerMin(),
				Status:         "ONLINE",
				LastHeartbeat:  time.Now(),
			}

			jsonData, err := json.Marshal(nodeData)
			if err == nil {
				// Store in Redis with 15-second TTL heartbeat expiration
				err = s.redisClient.Set(ctx, fmt.Sprintf("node:%s", reg.GetNodeId()), jsonData, 15*time.Second).Err()
				if err != nil {
					log.Printf("[Redis Error] Failed to store node registration: %v", err)
				}
			}

			// Send acknowledgment command back to agent
			err = stream.Send(&marketplace.OrchestratorCommand{
				Payload: &marketplace.OrchestratorCommand_Ack{
					Ack: &marketplace.AckCommand{
						Message: fmt.Sprintf("Node %s registered successfully", reg.GetNodeId()),
						Success: true,
					},
				},
			})
			if err != nil {
				log.Printf("[Orchestrator] Failed to send ACK to node %s: %v", reg.GetNodeId(), err)
			}

		case *marketplace.NodeMessage_Heartbeat:
			hb := payload.Heartbeat
			registeredNodeID = hb.GetNodeId()
			log.Printf("[Telemetry Heartbeat] Node: %s | Free VRAM: %d MB | Util: %.1f%% | Temp: %.1f°C | Status: %s",
				hb.GetNodeId(), hb.GetFreeVramMb(), hb.GetGpuUtilPercent(), hb.GetTempCelsius(), hb.GetStatus())

			redisKey := fmt.Sprintf("node:%s", hb.GetNodeId())
			
			// Retrieve existing node data from Redis to preserve registration details
			val, err := s.redisClient.Get(ctx, redisKey).Result()
			var nodeData NodeInfo
			if err == nil {
				json.Unmarshal([]byte(val), &nodeData)
			} else {
				nodeData.NodeID = hb.GetNodeId()
			}

			// Update telemetry fields
			nodeData.FreeVRAMMB = hb.GetFreeVramMb()
			nodeData.GPUUtilPercent = hb.GetGpuUtilPercent()
			nodeData.TempCelsius = hb.GetTempCelsius()
			nodeData.Status = hb.GetStatus()
			nodeData.LastHeartbeat = time.Now()

			jsonData, err := json.Marshal(nodeData)
			if err == nil {
				// Update in Redis with refreshed 15-second TTL
				err = s.redisClient.Set(ctx, redisKey, jsonData, 15*time.Second).Err()
				if err != nil {
					log.Printf("[Redis Error] Failed to update node heartbeat: %v", err)
				}
			}

		case *marketplace.NodeMessage_LogChunk:
			chunk := payload.LogChunk
			log.Printf("[Job Log] Job: %s | Node: %s | Log: %s | Completed: %v (Exit: %d)",
				chunk.GetJobId(), chunk.GetNodeId(), chunk.GetLogLine(), chunk.GetIsCompleted(), chunk.GetExitCode())
		}
	}
}

func main() {
	portFlag := flag.Int("port", 50051, "gRPC server port")
	redisAddrFlag := flag.String("redis-addr", "localhost:6379", "Redis address")
	flag.Parse()

	fmt.Println("==================================================")
	fmt.Println("  Decentralized Edge GPU Orchestrator Server")
	fmt.Println("==================================================")

	ctx := context.Background()

	// 1. Connect to Redis (edge_redis)
	redisClient := redis.NewClient(&redis.Options{
		Addr:     *redisAddrFlag,
		Password: "", // no password by default
		DB:       0,  // default DB
	})

	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Printf("[Warning] Failed to connect to Redis at %s: %v. Ensure Redis is running (e.g. docker compose up redis).", *redisAddrFlag, err)
	} else {
		fmt.Printf("[Success] Connected to Redis registry at %s\n", *redisAddrFlag)
	}

	// 2. Start gRPC Listener
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *portFlag))
	if err != nil {
		log.Fatalf("[Error] Failed to listen on port %d: %v", *portFlag, err)
	}

	grpcServer := grpc.NewServer()
	orchServer := &OrchestratorServer{
		redisClient: redisClient,
	}

	marketplace.RegisterComputeOrchestratorServer(grpcServer, orchServer)

	fmt.Printf("[gRPC] Orchestrator control plane listening on port %d...\n", *portFlag)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("[Error] gRPC server failed: %v", err)
	}
}
