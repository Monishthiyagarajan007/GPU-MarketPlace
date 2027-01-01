package sandbox

import (
	"context"
	"io"
	"os"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/client"
)

// DockerRunner manages secure container execution using the official Docker Go SDK.
type DockerRunner struct {
	cli *client.Client
}

// NewDockerRunner initializes a new Docker client wrapper.
func NewDockerRunner() (*DockerRunner, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, err
	}
	return &DockerRunner{cli: cli}, nil
}

// RunJobOptions defines parameters for running a secure sandbox container.
type RunJobOptions struct {
	Image   string   // e.g. "alpine:latest"
	Command []string // e.g. []string{"echo", "Hello from secure edge GPU sandbox!"}
	Env     []string // Environment variables
}

// RunJob pulls the image, creates container with security hardening, runs it, streams logs, and auto-removes.
func (r *DockerRunner) RunJob(ctx context.Context, opts RunJobOptions, logOut io.Writer) error {
	imageName := opts.Image
	if imageName == "" {
		imageName = "alpine:latest"
	}

	// 1. Pull Image with progress output
	reader, err := r.cli.ImagePull(ctx, imageName, types.ImagePullOptions{})
	if err != nil {
		return err
	}
	defer reader.Close()
	// Optionally pipe pull progress to logOut or io.Discard
	_, _ = io.Copy(io.Discard, reader)

	// 2. Configure Security & Resource Isolation (per .clinerules)
	hostConfig := &container.HostConfig{
		CapDrop:      []string{"ALL"},
		SecurityOpt:  []string{"no-new-privileges:true"},
		AutoRemove:   true,
		Tmpfs: map[string]string{
			"/workspace": "rw,noexec,nosuid,size=512m",
		},
		// Alternative mount configuration using Mounts:
		Mounts: []mount.Mount{
			{
				Type:   mount.TypeTmpfs,
				Target: "/workspace",
				TmpfsOptions: &mount.TmpfsOptions{
					SizeBytes: 512 * 1024 * 1024, // 512MB
					Mode:      01777,
				},
			},
		},
	}

	// 3. Create Container
	resp, err := r.cli.ContainerCreate(
		ctx,
		&container.Config{
			Image:      imageName,
			Cmd:        opts.Command,
			Env:        opts.Env,
			Tty:        false,
			WorkingDir: "/workspace",
		},
		hostConfig,
		nil,
		nil,
		"",
	)
	if err != nil {
		return err
	}

	// 4. Attach Logs (real-time streaming)
	logOptions := types.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     true,
		Details:    false,
	}

	logReader, err := r.cli.ContainerLogs(ctx, resp.ID, logOptions)
	if err != nil {
		return err
	}
	defer logReader.Close()

	// Start container
	if err := r.cli.ContainerStart(ctx, resp.ID, types.ContainerStartOptions{}); err != nil {
		logReader.Close()
		return err
	}

	// Stream logs to output writer (e.g. os.Stdout or streaming gRPC stream)
	if logOut == nil {
		logOut = os.Stdout
	}
	_, _ = io.Copy(logOut, logReader)

	// Wait for container completion
	statusCh, errCh := r.cli.ContainerWait(ctx, resp.ID, container.WaitConditionNotRunning)
	select {
	case err := <-errCh:
		if err != nil {
			return err
		}
	case <-statusCh:
	}

	return nil
}
