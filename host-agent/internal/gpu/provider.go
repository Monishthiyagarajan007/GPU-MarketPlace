package gpu

import (
	"context"
)

// GPUStats holds real-time telemetry metrics for a GPU node.
type GPUStats struct {
	Name             string  // e.g. "NVIDIA GeForce RTX 4060"
	VRAMTotalMB      uint64  // Total VRAM in MB (e.g. 8192)
	VRAMUsedMB       uint64  // Used VRAM in MB
	GPUUtilization   float64 // GPU utilization percentage (0.0 - 100.0)
	MemoryUtilization float64 // Memory utilization percentage (0.0 - 100.0)
	TemperatureC     float64 // Temperature in Celsius
	PowerUsageWatts  float64 // Power draw in Watts
}

// GPUProvider abstracts hardware telemetry and verification.
type GPUProvider interface {
	// GetStats retrieves real-time GPU performance and utilization stats.
	GetStats(ctx context.Context) (*GPUStats, error)
	
	// VerifyHardware checks if the GPU hardware is accessible and functional.
	VerifyHardware(ctx context.Context) error
	
	// RunBenchmark runs a quick diagnostic benchmark and returns score/results.
	RunBenchmark(ctx context.Context) (string, error)
}
