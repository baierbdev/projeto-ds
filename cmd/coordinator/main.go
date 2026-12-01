package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"minigrid/pkg/broker"
	"minigrid/pkg/coordinator"
	"minigrid/pkg/registry"
)

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	id := flag.String("id", envOrDefault("COORDINATOR_ID", "coord-1"), "Coordinator replica ID")
	grpcAddr := flag.String("grpc-addr", envOrDefault("GRPC_ADDR", ":50051"), "gRPC listen address")
	advertiseAddr := flag.String("advertise-addr", envOrDefault("ADVERTISE_ADDR", ""), "Advertised gRPC address for leader forwarding")
	etcdEndpoints := flag.String("etcd", envOrDefault("ETCD_ENDPOINTS", "localhost:2379"), "Comma-separated etcd endpoints")
	amqpURL := flag.String("amqp", envOrDefault("AMQP_URL", "amqp://guest:guest@localhost:5672/"), "RabbitMQ AMQP URL")
	ttl := flag.Int("election-ttl", 6, "Leader election session TTL in seconds")
	flag.Parse()

	if *advertiseAddr == "" {
		*advertiseAddr = *grpcAddr
	}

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

	srv := coordinator.New(coordinator.Config{
		ID:             *id,
		GRPCAddr:       *grpcAddr,
		AdvertiseAddr:  *advertiseAddr,
		ElectionTTLSec: *ttl,
	}, reg, brk)

	if err := srv.Run(ctx); err != nil {
		log.Fatalf("coordinator exited with error: %v", err)
	}
	log.Printf("[COORDINATOR] shutdown complete id=%s", *id)
}
