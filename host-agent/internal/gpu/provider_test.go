package gpu

import (
	"context"
	"testing"
)

func TestMockProvider(t *testing.T) {
	ctx := context.Background()
	provider := NewMockProvider()

	// Test Hardware Verification
	if err := provider.VerifyHardware(ctx); err != nil {
		t.Fatalf("VerifyHardware failed: %v", err)
	}

	// Test Stats
	stats, err := provider.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats failed: %v", err)
	}

	if stats.Name != "NVIDIA GeForce RTX 4060 (Mock)" {
		t.Errorf("Unexpected GPU name: %s", stats.Name)
	}
	if stats.VRAMTotalMB != 8192 {
		t.Errorf("Expected VRAM total 8192 MB, got %d", stats.VRAMTotalMB)
	}
	if stats.GPUUtilization < 0 || stats.GPUUtilization > 100 {
		t.Errorf("Invalid GPU utilization: %.1f", stats.GPUUtilization)
	}

	// Test Benchmark
	score, err := provider.RunBenchmark(ctx)
	if err != nil {
		t.Fatalf("RunBenchmark failed: %v", err)
	}
	if score == "" {
		t.Error("Expected non-empty benchmark score")
	}
}

func TestNVMLProviderStub(t *testing.T) {
	ctx := context.Background()
	provider := NewNVMLProvider()

	if _, err := provider.GetStats(ctx); err == nil {
		t.Error("Expected error from NVMLProvider stub GetStats")
	}
	if err := provider.VerifyHardware(ctx); err == nil {
		t.Error("Expected error from NVMLProvider stub VerifyHardware")
	}
}
