package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	db := InitDB()
	defer db.Close()

	rdb := NewRedisClient()
	defer rdb.Close()

	// Ensure the Redis Stream consumer group exists before workers start polling.
	// This is idempotent — BUSYGROUP error on restarts is silently ignored.
	ctx0 := context.Background()
	if err := EnsureConsumerGroup(ctx0, rdb); err != nil {
		log.Fatalf("[main] failed to create consumer group: %v", err)
	}
	log.Printf("[main] consumer group %q ready on stream %q", GroupName, StreamName)

	// WORKER_CONCURRENCY controls how many jobs this pod processes in parallel.
	concurrency := 1
	if n := os.Getenv("WORKER_CONCURRENCY"); n != "" {
		if v, err := strconv.Atoi(n); err == nil && v > 0 {
			concurrency = v
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Expose Prometheus metrics on a dedicated port so Kubernetes can scrape
	// each pod independently via pod annotations.
	metricsPort := getEnv("METRICS_PORT", "9091")
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		log.Printf("[metrics] worker metrics listening on :%s/metrics", metricsPort)
		if err := http.ListenAndServe(":"+metricsPort, mux); err != nil {
			log.Printf("[metrics] server error: %v", err)
		}
	}()

	// Graceful shutdown on SIGTERM (Kubernetes pod termination) or SIGINT (Ctrl+C).
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-sigCh
		log.Printf("[main] received %v — draining in-flight jobs then stopping...", sig)
		cancel()
	}()

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		w := &Worker{
			id:  uuid.New().String()[:8],
			db:  db,
			rdb: rdb,
		}
		go func() {
			defer wg.Done()
			w.Start(ctx)
		}()
	}

	wg.Wait()
	log.Println("[main] all workers stopped")
}
