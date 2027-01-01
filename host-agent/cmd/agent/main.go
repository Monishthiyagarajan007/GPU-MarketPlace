package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/edge-gpu-marketplace/host-agent/internal/gpu"
	"github.com/edge-gpu-marketplace/host-agent/internal/sandbox"
	"github.com/edge-gpu-marketplace/proto"
)

func main() {
	mockGPUFlag := flag.Bool("mock-gpu", true, "Use simulated GPU (RTX 4060)")
	testRunFlag := flag.Bool("test-run", false, "Execute test sandbox on startup")
	imageFlag := flag.String("image", "alpine:latest", "Docker image")
	orchestratorAddrFlag := flag.String("orchestrator-addr", "localhost:50051", "Orchestrator gRPC address")
	nodeIDFlag := flag.String("node-id", "", "Unique node identifier")
	flag.Parse()

	fmt.Println("==================================================")
	fmt.Println("  Decentralized Edge GPU & AI Compute Host Agent")
	fmt.Println("==================================================")

	ctx := context.Background()

	nodeID := *nodeIDFlag
	if nodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			nodeID = "host-node-rtx4060"
		} else {
			nodeID = fmt.Sprintf("node-%s", hostname)
		}
	}
	fmt.Printf("[Config] Node ID: %s | Orchestrator: %s\n", nodeID, *orchestratorAddrFlag)

	var gpuProvider gpu.GPUProvider
	if *mockGPUFlag {
		gpuProvider = gpu.NewMockProvider()
	} else {
		gpuProvider = gpu.NewNVMLProvider()
	}

	if err := gpuProvider.VerifyHardware(ctx); err != nil {
		log.Printf("[Warning] Hardware verification: %v", err)
	}

	stats, err := gpuProvider.GetStats(ctx)
	if err != nil {
		log.Fatalf("[Error] Failed to fetch stats: %v", err)
	}
	fmt.Printf("[Telemetry] GPU: %s | VRAM: %dMB/%dMB\n", stats.Name, stats.VRAMUsedMB, stats.VRAMTotalMB)

	benchmarkResult, err := gpuProvider.RunBenchmark(ctx)
	var benchmarkScore float64 = 1250.5
	if err == nil {
		fmt.Printf("[Benchmark] %s\n", benchmarkResult)
	}

	if *testRunFlag {
		runner, err := sandbox.NewDockerRunner()
		if err == nil {
			jobOpts := sandbox.RunJobOptions{Image: *imageFlag, Command: []string{"sh", "-c", "echo 'test'"}}
			runner.RunJob(ctx, jobOpts, os.Stdout)
		}
	}

	conn, err := grpc.Dial(*orchestratorAddrFlag, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[Error] Failed to connect to orchestrator: %v", err)
	}
	defer conn.Close()

	client := marketplace.NewComputeOrchestratorClient(conn)
	stream, err := client.StreamNodeEvents(ctx)
	if err != nil {
		log.Fatalf("[Error] Failed to open stream: %v", err)
	}

	regMsg := &marketplace.NodeMessage{
		Payload: &marketplace.NodeMessage_Registration{
			Registration: &marketplace.NodeRegistration{
				NodeId:         nodeID,
				GpuModel:       stats.Name,
				TotalVramMb:    int64(stats.VRAMTotalMB),
				BenchmarkScore: benchmarkScore,
				PricePerMin:    0.05,
			},
		},
	}

	if err := stream.Send(regMsg); err != nil {
		log.Fatalf("[Error] Failed to send registration: %v", err)
	}
	fmt.Println("[gRPC] Sent NodeRegistration successfully.")

	go func() {
		for {
			cmd, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				log.Printf("[gRPC Error] %v", err)
				return
			}
			switch payload := cmd.Payload.(type) {
			case *marketplace.OrchestratorCommand_StartJob:
				fmt.Printf("[Command] StartJob: %s\n", payload.StartJob.GetJobId())
			case *marketplace.OrchestratorCommand_Ack:
				fmt.Printf("[ACK] %s\n", payload.Ack.GetMessage())
			}
		}
	}()

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	fmt.Println("[gRPC] Streaming live GPU telemetry every 3 seconds...")

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			currentStats, err := gpuProvider.GetStats(ctx)
			if err != nil {
				continue
			}
			freeVram := currentStats.VRAMTotalMB - currentStats.VRAMUsedMB
			hbMsg := &marketplace.NodeMessage{
				Payload: &marketplace.NodeMessage_Heartbeat{
					Heartbeat: &marketplace.TelemetryHeartbeat{
						NodeId:         nodeID,
						FreeVramMb:     int64(freeVram),
						GpuUtilPercent: currentStats.GPUUtilization,
						TempCelsius:    currentStats.TemperatureC,
						Status:         "ONLINE",
					},
				},
			}
			if err := stream.Send(hbMsg); err != nil {
				log.Printf("[gRPC Error] Heartbeat send failed: %v", err)
				return
			}
			fmt.Printf("[Telemetry] VRAM Free: %dMB | Util: %.1f%% | Temp: %.1f°C\n",
				freeVram, currentStats.GPUUtilization, currentStats.TemperatureC)
		}
	}
}
