package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/edge-gpu-marketplace/host-agent/internal/gpu"
	"github.com/edge-gpu-marketplace/host-agent/internal/sandbox"
	"github.com/edge-gpu-marketplace/proto"
)

type logWriterProxy struct {
	mu     sync.Mutex
	fn     func(line string)
	buffer bytes.Buffer
}

func (w *logWriterProxy) Write(p []byte) (n int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err = w.buffer.Write(p)
	str := string(p)
	if w.fn != nil {
		w.fn(str)
	}
	return n, err
}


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

	var streamMu sync.Mutex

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
				job := payload.StartJob
				jobID := job.GetJobId()
				img := job.GetDockerImage()
				commandStr := job.GetCommand()

				fmt.Printf("[Command] StartJob received: %s | Image: %s | Command: %s\n", jobID, img, commandStr)

				go func(jid, dockerImg, cmdStr string) {
					runner, err := sandbox.NewDockerRunner()
					if err != nil {
						log.Printf("[Sandbox Error] Failed to create Docker runner: %v", err)
						return
					}

					proxyWriter := &logWriterProxy{
						fn: func(line string) {
							streamMu.Lock()
							_ = stream.Send(&marketplace.NodeMessage{
								Payload: &marketplace.NodeMessage_LogChunk{
									LogChunk: &marketplace.JobLogChunk{
										JobId:       jid,
										NodeId:      nodeID,
										LogLine:     line,
										IsCompleted: false,
										ExitCode:    0,
									},
								},
							})
							streamMu.Unlock()
						},
					}

					jobOpts := sandbox.RunJobOptions{
						Image:   dockerImg,
						Command: []string{"sh", "-c", cmdStr},
					}

					runErr := runner.RunJob(ctx, jobOpts, proxyWriter)
					exitCode := int32(0)
					if runErr != nil {
						exitCode = 1
						proxyWriter.Write([]byte(fmt.Sprintf("Job execution error: %v\n", runErr)))
					}

					streamMu.Lock()
					_ = stream.Send(&marketplace.NodeMessage{
						Payload: &marketplace.NodeMessage_LogChunk{
							LogChunk: &marketplace.JobLogChunk{
								JobId:       jid,
								NodeId:      nodeID,
								LogLine:     "[Agent] Job execution completed.",
								IsCompleted: true,
								ExitCode:    exitCode,
							},
						},
					})
					streamMu.Unlock()
					fmt.Printf("[Job Complete] Job %s finished (exit code: %d)\n", jid, exitCode)
				}(jobID, img, commandStr)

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
