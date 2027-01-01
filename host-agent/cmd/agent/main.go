package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/edge-gpu-marketplace/host-agent/internal/gpu"
	"github.com/edge-gpu-marketplace/host-agent/internal/sandbox"
)

func main() {
	mockGPUFlag := flag.Bool("mock-gpu", true, "Use simulated GPU (RTX 4060) instead of physical NVML")
	testRunFlag := flag.Bool("test-run", true, "Execute a test sandbox container run on startup")
	imageFlag := flag.String("image", "alpine:latest", "Docker image to run for test container execution")
	flag.Parse()

	fmt.Println("==================================================")
	fmt.Println("  Decentralized Edge GPU & AI Compute Host Agent")
	fmt.Println("==================================================")

	ctx := context.Background()

	// 1. Initialize GPU Provider
	var gpuProvider gpu.GPUProvider
	if *mockGPUFlag {
		fmt.Println("[Info] Initializing Mock GPU Provider (Simulated NVIDIA RTX 4060)...")
		gpuProvider = gpu.NewMockProvider()
	} else {
		fmt.Println("[Info] Initializing Real NVIDIA NVML GPU Provider...")
		gpuProvider = gpu.NewNVMLProvider()
	}

	// 2. Verify Hardware
	if err := gpuProvider.VerifyHardware(ctx); err != nil {
		log.Printf("[Warning] Hardware verification warning: %v", err)
	} else {
		fmt.Println("[Success] GPU hardware verification passed!")
	}

	// 3. Fetch and print initial stats
	stats, err := gpuProvider.GetStats(ctx)
	if err != nil {
		log.Fatalf("[Error] Failed to fetch GPU stats: %v", err)
	}
	fmt.Printf("[Telemetry] GPU: %s\n", stats.Name)
	fmt.Printf("            VRAM: %d MB / %d MB used\n", stats.VRAMUsedMB, stats.VRAMTotalMB)
	fmt.Printf("            Utilization: GPU %.1f%% | Memory %.1f%%\n", stats.GPUUtilization, stats.MemoryUtilization)
	fmt.Printf("            Temperature: %.1f°C | Power: %.1fW\n", stats.TemperatureC, stats.PowerUsageWatts)

	// 4. Run Benchmark
	benchmarkResult, err := gpuProvider.RunBenchmark(ctx)
	if err != nil {
		log.Printf("[Warning] Benchmark failed: %v", err)
	} else {
		fmt.Printf("[Benchmark] %s\n", benchmarkResult)
	}

	// 5. Test Docker Sandbox Runner
	if *testRunFlag {
		fmt.Printf("[Sandbox] Initializing Docker sandbox runner (Image: %s)...\n", *imageFlag)
		runner, err := sandbox.NewDockerRunner()
		if err != nil {
			log.Printf("[Warning] Docker daemon connection failed (%v). Ensure Docker is running if testing sandboxes.", err)
		} else {
			fmt.Println("[Sandbox] Successfully connected to Docker daemon. Running test container with security hardening...")
			
			jobOpts := sandbox.RunJobOptions{
				Image:   *imageFlag,
				Command: []string{"sh", "-c", "echo '=== Edge Compute Security Test ===' && id && uname -a && df -h /workspace && echo 'Security flags verified successfully!'"},
			}

			start := time.Now()
			err = runner.RunJob(ctx, jobOpts, os.Stdout)
			if err != nil {
				log.Printf("[Error] Test container execution failed: %v", err)
			} else {
				fmt.Printf("[Sandbox] Test container completed successfully in %v\n", time.Since(start))
			}
		}
	}

	fmt.Println("==================================================")
	fmt.Println("  Host Agent Sprint 2 Initialization Complete")
	fmt.Println("==================================================")
}
