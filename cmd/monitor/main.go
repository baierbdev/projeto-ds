package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"minigrid/pkg/middleware"
)

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	coords := flag.String("coordinators", envOrDefault("COORDINATORS", "localhost:50051,localhost:50052"), "Comma-separated coordinator gRPC endpoints")
	filter := flag.String("task", "", "Optional task ID filter (empty = all tasks)")
	statusInterval := flag.Duration("status-interval", 15*time.Second, "Cluster snapshot print interval")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	endpoints := strings.Split(*coords, ",")
	client, err := middleware.NewClient(middleware.ClientConfig{
		Endpoints: endpoints,
		Origin:    "minigrid-monitor",
	})
	if err != nil {
		log.Fatalf("init middleware client: %v", err)
	}
	defer client.Close()

	fmt.Println("===============================================================")
	fmt.Println(" MiniGrid Pub/Sub Monitoring Dashboard")
	fmt.Printf(" Coordinators: %v\n", endpoints)
	fmt.Println("===============================================================")

	eventsCh, err := client.SubscribeEvents(ctx, *filter)
	if err != nil {
		log.Fatalf("subscribe events: %v", err)
	}

	printCluster := func() {
		qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		st, err := client.GetClusterStatus(qCtx)
		if err != nil {
			fmt.Printf("[CLUSTER] unavailable: %v\n", err)
			return
		}
		fmt.Printf("\n[CLUSTER] leader=%s (%s) responder=%s workers=%d\n",
			st.GetLeaderId(), st.GetLeaderAddr(), st.GetCoordinatorId(), len(st.GetWorkers()))
		for _, w := range st.GetWorkers() {
			fmt.Printf("  - worker=%s arch=%s virt=%s runtime=%s load=%.0f%% caps=%v\n",
				w.GetId(), w.GetArch(), w.GetVirtType(), w.GetVmRuntime(), w.GetLoadPercent(), w.GetCapabilities())
		}
		fmt.Println()
	}

	// Wait briefly for initial cluster boot, then print snapshot periodically.
	go func() {
		time.Sleep(2 * time.Second)
		printCluster()
		ticker := time.NewTicker(*statusInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				printCluster()
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n[MONITOR] shutting down")
			return
		case ev, ok := <-eventsCh:
			if !ok {
				return
			}
			ts := time.Unix(ev.TimestampUnix, 0).Format("15:04:05")
			stepStr := ""
			if ev.TotalSteps > 0 {
				stepStr = fmt.Sprintf(" step=%d/%d", ev.Step, ev.TotalSteps)
			}
			workerStr := ""
			if ev.WorkerID != "" {
				workerStr = fmt.Sprintf(" worker=%s(%s/%s)", ev.WorkerID, ev.WorkerArch, ev.WorkerVirt)
			}
			fmt.Printf("[%s] [PUB/SUB] task=%s status=%-12s%s%s | %s\n",
				ts, ev.TaskID, ev.Status, workerStr, stepStr, ev.Message)
		}
	}
}
