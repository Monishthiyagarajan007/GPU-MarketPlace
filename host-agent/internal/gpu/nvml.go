package gpu

import (
	"context"
	"errors"
)

// NVMLProvider is a stub for real NVIDIA GPUs using NVML bindings.
type NVMLProvider struct{}

// NewNVMLProvider creates a new NVMLProvider instance.
func NewNVMLProvider() *NVMLProvider {
	return &NVMLProvider{}
}

func (n *NVMLProvider) GetStats(ctx context.Context) (*GPUStats, error) {
	return nil, errors.New("NVMLProvider not implemented in this build (requires NVIDIA drivers & Cgo)")
}

func (n *NVMLProvider) VerifyHardware(ctx context.Context) error {
	return errors.New("NVML device initialization failed: libnvidia-ml.so not found")
}

func (n *NVMLProvider) RunBenchmark(ctx context.Context) (string, error) {
	return "", errors.New("NVML benchmark unavailable")
}
