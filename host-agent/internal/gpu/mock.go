package gpu

import (
	"context"
	"math/rand"
	"time"
)


// MockProvider simulates an NVIDIA RTX 4060 (8GB VRAM) for local testing.
type MockProvider struct {
	rng *rand.Rand
}

// NewMockProvider creates a new MockProvider instance.
func NewMockProvider() *MockProvider {
	return &MockProvider{
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (m *MockProvider) GetStats(ctx context.Context) (*GPUStats, error) {
	// Simulate realistic dynamic stats for RTX 4060 (8192 MB VRAM)
	baseUtil := 15.0 + m.rng.Float64()*35.0      // 15% - 50%
	baseMemUtil := 25.0 + m.rng.Float64()*20.0   // 25% - 45%
	usedVRAM := uint64(float64(8192) * (baseMemUtil / 100.0))
	temp := 42.0 + m.rng.Float64()*15.0          // 42°C - 57°C
	power := 25.0 + m.rng.Float64()*30.0         // 25W - 55W

	return &GPUStats{
		Name:              "NVIDIA GeForce RTX 4060 (Mock)",
		VRAMTotalMB:       8192,
		VRAMUsedMB:        usedVRAM,
		GPUUtilization:    baseUtil,
		MemoryUtilization: baseMemUtil,
		TemperatureC:      temp,
		PowerUsageWatts:   power,
	}, nil
}

func (m *MockProvider) VerifyHardware(ctx context.Context) error {
	// Simulate hardware check success
	time.Sleep(100 * time.Millisecond)
	return nil
}

func (m *MockProvider) RunBenchmark(ctx context.Context) (string, error) {
	time.Sleep(500 * time.Millisecond)
	return "Mock RTX 4060 Benchmark Score: 14,250 TFLOPS-equivalent (FP16 Pass)", nil
}
