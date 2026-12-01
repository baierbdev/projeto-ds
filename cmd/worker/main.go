package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"minigrid/pkg/broker"
	"minigrid/pkg/registry"
	"minigrid/pkg/worker"
)

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	id := flag.String("id", envOrDefault("WORKER_ID", ""), "Worker unique ID (auto-generated if empty)")
	arch := flag.String("arch", envOrDefault("WORKER_ARCH", runtime.GOARCH), "Worker CPU architecture (e.g. amd64, arm64)")
	virtType := flag.String("virt-type", envOrDefault("WORKER_VIRT", "container"), "Virtualization type (container or process-vm)")
	vmRuntime := flag.String("vm-runtime", envOrDefault("WORKER_RUNTIME", "python3-vm"), "Runtime label (e.g. python3-vm, jvm+python3-vm)")
	caps := flag.String("caps", envOrDefault("WORKER_CAPS", "portable,legacy_cli"), "Comma-separated capabilities (portable,jvm,legacy_cli)")
	addr := flag.String("addr", envOrDefault("WORKER_ADDR", ""), "Optional worker host label")
	maxTasks := flag.Int("max-tasks", 2, "Maximum concurrent task capacity")
	leaseTTL := flag.Int64("lease-ttl", 6, "etcd registration lease TTL in seconds")
	etcdEndpoints := flag.String("etcd", envOrDefault("ETCD_ENDPOINTS", "localhost:2379"), "Comma-separated etcd endpoints")
	amqpURL := flag.String("amqp", envOrDefault("AMQP_URL", "amqp://guest:guest@localhost:5672/"), "RabbitMQ AMQP URL")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	endpoints := strings.Split(*etcdEndpoints, ",")
	reg, err := registry.NewEtcdRegistry(ctx, endpoints)
	if err != nil {
		log.Fatalf("init etcd registry: %v", err)
	}
	defer reg.Close()

	brk, err := broker.NewRabbitMQBroker(ctx, *amqpURL)
	if err != nil {
		log.Fatalf("init rabbitmq broker: %v", err)
	}
	defer brk.Close()

	capSlice := strings.Split(*caps, ",")
	for i := range capSlice {
		capSlice[i] = strings.TrimSpace(capSlice[i])
	}

	if *addr == "" {
		host, _ := os.Hostname()
		*addr = host
	}

	w := worker.New(worker.Config{
		ID:           *id,
		Arch:         *arch,
		VirtType:     *virtType,
		VMRuntime:    *vmRuntime,
		Capabilities: capSlice,
		Address:      *addr,
		MaxTasks:     int32(*maxTasks),
		LeaseTTLSec:  *leaseTTL,
	}, brk, reg)

	// Allow SIGUSR1 to simulate CPU/memory overload migration without killing the process.
	overloadCh := make(chan os.Signal, 1)
	signal.Notify(overloadCh, syscall.SIGUSR1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-overloadCh:
				log.Printf("[WORKER] SIGUSR1 received: simulating node overload migration")
				w.TriggerMigration("SIGUSR1_node_overloaded")
			}
		}
	}()

	if err := w.Run(ctx); err != nil {
		log.Fatalf("worker exited with error: %v", err)
	}
	log.Printf("[WORKER] clean shutdown complete")
}
