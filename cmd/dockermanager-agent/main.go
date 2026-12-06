package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/RELAY-CN/DockerManager-Agent/internal/agent"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("Agent stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	lockPath := os.Getenv("DM_LOCK_FILE")
	if lockPath == "" {
		lockPath = "/run/dockermanager-agent.lock"
	}
	lock, err := agent.Lock(lockPath)
	if err != nil {
		return err
	}
	defer lock.Close()
	socket := os.Getenv("DM_DOCKER_SOCKET")
	if socket == "" {
		socket = "/var/run/docker.sock"
	}
	docker, err := agent.NewDocker(socket)
	if err != nil {
		return err
	}
	defer docker.Close()
	runner, err := agent.NewRunner(os.Getenv("DM_MANAGER_URL"), os.Getenv("DM_NODE_TOKEN"), docker)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runner.Run(ctx)
}
