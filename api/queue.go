package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

// StreamName is the Redis Stream key used as the job queue.
// Workers consume via a consumer group for at-least-once delivery.
const StreamName = "job_stream"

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

	log.Println("[redis] connected to Redis")
	return rdb
}

// Enqueue adds a job ID to the Redis Stream.
// Workers read from this stream via a consumer group (XREADGROUP),
// providing at-least-once delivery semantics with explicit acknowledgment (XACK).
func Enqueue(ctx context.Context, rdb *redis.Client, jobID string) error {
	return rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamName,
		Values: map[string]interface{}{
			"job_id": jobID,
		},
	}).Err()
}
