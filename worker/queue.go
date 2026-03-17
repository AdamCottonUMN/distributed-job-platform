package main

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// StreamName is the Redis Stream key. Must match the API service constant.
	StreamName = "job_stream"

	// GroupName is the consumer group name. All worker pods share this group.
	// Redis delivers each message to exactly one consumer in the group.
	GroupName = "workers"

	// PollTimeout is how long XREADGROUP blocks before returning nil.
	// Keeping this finite (vs. 0) lets the worker check ctx.Done() periodically.
	PollTimeout = 30 * time.Second

	// ReclaimMinIdle is how long a message must be idle (unACKed) before
	// XAUTOCLAIM considers it abandoned and reassigns it to another worker.
	// Should be safely longer than the longest expected task duration.
	ReclaimMinIdle = 2 * time.Minute
)

// NewRedisClient creates a Redis client and waits for connectivity.
func NewRedisClient() *redis.Client {
	addr := getEnv("REDIS_ADDR", "localhost:6379")

	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: os.Getenv("REDIS_PASSWORD"),
		DB:       0,
	})

	for i := 1; i <= 30; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := rdb.Ping(ctx).Err()
		cancel()
		if err == nil {
			break
		}
		log.Printf("[redis] waiting for redis (attempt %d/30): %v", i, err)
		time.Sleep(2 * time.Second)
	}

	log.Println("[redis] worker connected to Redis")
	return rdb
}

// EnsureConsumerGroup creates the consumer group if it does not already exist.
// Uses MKSTREAM so the stream itself is created if absent.
// The start offset "$" means the group only receives messages added after creation —
// correct for a fresh deployment. On restart, the group already exists so the
// BUSYGROUP error is ignored and the existing offset is preserved.
func EnsureConsumerGroup(ctx context.Context, rdb *redis.Client) error {
	err := rdb.XGroupCreateMkStream(ctx, StreamName, GroupName, "$").Err()
	if err != nil && strings.Contains(err.Error(), "BUSYGROUP") {
		// Group already exists — this is expected on worker restarts.
		return nil
	}
	return err
}
