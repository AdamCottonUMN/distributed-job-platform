package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// MaxRetries is the maximum number of attempts before a job is permanently failed.
const MaxRetries = 3

// Worker polls the Redis Stream consumer group and processes jobs.
type Worker struct {
	id  string
	db  *sql.DB
	rdb *redis.Client
}

// jobRecord holds the data fetched from PostgreSQL for a single job.
type jobRecord struct {
	id         string
	taskType   string
	payload    json.RawMessage
	retryCount int
}

// Start runs the worker's main loop until ctx is cancelled.
// Also launches a background goroutine to reclaim messages from crashed workers.
func (w *Worker) Start(ctx context.Context) {
	log.Printf("[worker:%s] started — consuming from stream %q group %q", w.id, StreamName, GroupName)

	// Reclaim messages that were delivered to a crashed worker and never ACKed.
	go w.reclaimLoop(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Printf("[worker:%s] context cancelled, stopping", w.id)
			return
		default:
			if err := w.pollAndProcess(ctx); err != nil {
				log.Printf("[worker:%s] error: %v", w.id, err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}
	}
}

// pollAndProcess reads one message from the stream consumer group and processes it.
// ">" means: only messages not yet delivered to any consumer in this group.
func (w *Worker) pollAndProcess(ctx context.Context) error {
	streams, err := w.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    GroupName,
		Consumer: w.id,
		Streams:  []string{StreamName, ">"},
		Count:    1,
		Block:    PollTimeout,
	}).Result()

	if err == redis.Nil {
		return nil // Timeout — no messages available, loop again.
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return nil
	}
	if err != nil {
		return fmt.Errorf("xreadgroup: %w", err)
	}

	for _, stream := range streams {
		for _, msg := range stream.Messages {
			jobID, ok := msg.Values["job_id"].(string)
			if !ok || jobID == "" {
				// Malformed message — ACK to remove it from pending and move on.
				log.Printf("[worker:%s] malformed message %s — discarding", w.id, msg.ID)
				_ = w.rdb.XAck(ctx, StreamName, GroupName, msg.ID).Err()
				continue
			}
			log.Printf("[worker:%s] received message %s for job %s", w.id, msg.ID, jobID)
			if err := w.processJob(ctx, msg.ID, jobID); err != nil {
				return err
			}
		}
	}
	return nil
}

// processJob executes the full job lifecycle: claim → fetch → execute → persist → ACK.
func (w *Worker) processJob(ctx context.Context, msgID, jobID string) error {
	// Optimistic claim: atomically transition status queued → running.
	// Returns 0 rows if another worker already claimed this job (race scenario).
	res, err := w.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'running', updated_at = NOW()
		WHERE id = $1 AND status = 'queued'
	`, jobID)
	if err != nil {
		return fmt.Errorf("claim %s: %w", jobID, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		// Job already processed or in-flight — clean up the pending entry.
		log.Printf("[worker:%s] job %s already claimed — ACKing stale message %s", w.id, jobID, msgID)
		_ = w.rdb.XAck(ctx, StreamName, GroupName, msgID).Err()
		return nil
	}

	// Fetch the full job record.
	var job jobRecord
	var payload []byte
	err = w.db.QueryRowContext(ctx, `
		SELECT id, task_type, payload, retry_count
		FROM jobs WHERE id = $1
	`, jobID).Scan(&job.id, &job.taskType, &payload, &job.retryCount)
	if err == sql.ErrNoRows {
		log.Printf("[worker:%s] job %s vanished after claim — ACKing", w.id, jobID)
		_ = w.rdb.XAck(ctx, StreamName, GroupName, msgID).Err()
		return nil
	}
	if err != nil {
		return fmt.Errorf("fetch %s: %w", jobID, err)
	}
	job.payload = json.RawMessage(payload)

	log.Printf("[worker:%s] executing %s job %s (attempt %d/%d)",
		w.id, job.taskType, job.id, job.retryCount+1, MaxRetries)

	start := time.Now()
	result, taskErr := ExecuteTask(ctx, job.taskType, job.payload)
	duration := time.Since(start)

	if taskErr != nil {
		log.Printf("[worker:%s] job %s failed after %s: %v", w.id, job.id, duration.Round(time.Millisecond), taskErr)
		return w.handleFailure(ctx, msgID, job, taskErr)
	}

	// Record metrics for successful execution.
	jobDuration.WithLabelValues(job.taskType).Observe(duration.Seconds())
	jobsProcessedTotal.WithLabelValues(job.taskType, "completed").Inc()

	// Persist result and mark completed.
	resultJSON, _ := json.Marshal(result)
	if _, err := w.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'completed',
		    result = $2,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
	`, job.id, resultJSON); err != nil {
		return fmt.Errorf("mark completed %s: %w", job.id, err)
	}

	// Acknowledge the message — removes it from the pending list.
	if err := w.rdb.XAck(ctx, StreamName, GroupName, msgID).Err(); err != nil {
		log.Printf("[worker:%s] XACK failed for %s (job still completed): %v", w.id, msgID, err)
	}

	log.Printf("[worker:%s] job %s completed in %s", w.id, job.id, duration.Round(time.Millisecond))
	return nil
}

// handleFailure increments the retry counter and either re-queues the job
// (by ACKing the current message and XADDing a new one) or marks it failed.
//
// Re-adding to the stream (rather than leaving unACKed) gives immediate retry
// instead of waiting for XAUTOCLAIM's MinIdle timeout.
func (w *Worker) handleFailure(ctx context.Context, msgID string, job jobRecord, taskErr error) error {
	newRetryCount := job.retryCount + 1

	if newRetryCount < MaxRetries {
		// Reset job to queued state with incremented retry count.
		if _, err := w.db.ExecContext(ctx, `
			UPDATE jobs
			SET status = 'queued', retry_count = $2, updated_at = NOW()
			WHERE id = $1
		`, job.id, newRetryCount); err != nil {
			return fmt.Errorf("reset for retry %s: %w", job.id, err)
		}

		// ACK the current stream entry, then add a fresh entry for the retry.
		// This keeps the pending list clean and triggers immediate re-processing.
		_ = w.rdb.XAck(ctx, StreamName, GroupName, msgID).Err()
		if err := w.rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: StreamName,
			Values: map[string]interface{}{"job_id": job.id},
		}).Err(); err != nil {
			return fmt.Errorf("re-enqueue %s: %w", job.id, err)
		}

		jobsProcessedTotal.WithLabelValues(job.taskType, "retried").Inc()
		log.Printf("[worker:%s] job %s re-queued (attempt %d/%d)", w.id, job.id, newRetryCount, MaxRetries)
		return nil
	}

	// Permanently failed — store error in result column.
	errResult, _ := json.Marshal(map[string]string{"error": taskErr.Error()})
	if _, err := w.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'failed',
		    result = $2,
		    retry_count = $3,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
	`, job.id, errResult, newRetryCount); err != nil {
		return fmt.Errorf("mark failed %s: %w", job.id, err)
	}

	_ = w.rdb.XAck(ctx, StreamName, GroupName, msgID).Err()
	jobsProcessedTotal.WithLabelValues(job.taskType, "failed").Inc()
	log.Printf("[worker:%s] job %s permanently failed after %d attempts: %v", w.id, job.id, newRetryCount, taskErr)
	return nil
}

// reclaimLoop runs periodically to recover messages that were delivered to a
// worker that crashed before it could XACK them.
func (w *Worker) reclaimLoop(ctx context.Context) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.reclaimPending(ctx)
		}
	}
}

// reclaimPending uses XAUTOCLAIM to take ownership of messages that have been
// pending (unACKed) for longer than ReclaimMinIdle, then processes them.
func (w *Worker) reclaimPending(ctx context.Context) {
	// Update queue depth metric while we're here.
	if info, err := w.rdb.XPending(ctx, StreamName, GroupName).Result(); err == nil {
		queueDepth.Set(float64(info.Count))
	}

	msgs, _, err := w.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   StreamName,
		Group:    GroupName,
		Consumer: w.id,
		MinIdle:  ReclaimMinIdle,
		Start:    "0-0",
		Count:    10,
	}).Result()
	if err != nil {
		log.Printf("[worker:%s] xautoclaim error: %v", w.id, err)
		return
	}

	for _, msg := range msgs {
		jobID, ok := msg.Values["job_id"].(string)
		if !ok || jobID == "" {
			_ = w.rdb.XAck(ctx, StreamName, GroupName, msg.ID).Err()
			continue
		}
		log.Printf("[worker:%s] reclaiming abandoned message %s for job %s", w.id, msg.ID, jobID)
		if err := w.processJob(ctx, msg.ID, jobID); err != nil {
			log.Printf("[worker:%s] reclaim error for %s: %v", w.id, jobID, err)
		}
	}
}
