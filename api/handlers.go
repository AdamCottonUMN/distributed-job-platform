package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// Handler holds shared dependencies for all HTTP handlers.
type Handler struct {
	db  *sql.DB
	rdb *redis.Client
}

// Job represents the full job record returned by the API.
type Job struct {
	ID          string          `json:"id"`
	TaskType    string          `json:"task_type"`
	Status      string          `json:"status"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	RetryCount  int             `json:"retry_count"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
}

// submitJobRequest is the body for POST /jobs.
type submitJobRequest struct {
	TaskType string          `json:"task_type" binding:"required"`
	Payload  json.RawMessage `json:"payload"`
}

// Health handles GET /health — used by Kubernetes readiness/liveness probes.
func (h *Handler) Health(c *gin.Context) {
	dbOK := "ok"
	if err := h.db.PingContext(c.Request.Context()); err != nil {
		dbOK = "error: " + err.Error()
	}

	redisOK := "ok"
	if err := h.rdb.Ping(c.Request.Context()).Err(); err != nil {
		redisOK = "error: " + err.Error()
	}

	status := http.StatusOK
	if dbOK != "ok" || redisOK != "ok" {
		status = http.StatusServiceUnavailable
	}

	c.JSON(status, gin.H{
		"status":   map[bool]string{true: "ok", false: "degraded"}[status == http.StatusOK],
		"postgres": dbOK,
		"redis":    redisOK,
	})
}

// SubmitJob handles POST /jobs.
// Inserts a job record into PostgreSQL, then pushes the job ID to Redis.
func (h *Handler) SubmitJob(c *gin.Context) {
	var req submitJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Default empty payload if none provided.
	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}

	jobID := uuid.New().String()

	_, err := h.db.ExecContext(c.Request.Context(), `
		INSERT INTO jobs (id, task_type, status, payload)
		VALUES ($1, $2, 'queued', $3)
	`, jobID, req.TaskType, []byte(payload))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create job"})
		return
	}

	if err := Enqueue(c.Request.Context(), h.rdb, jobID); err != nil {
		// Job exists in DB but is not queued. A recovery mechanism would
		// periodically scan for jobs stuck in 'queued' state with no queue entry.
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue job"})
		return
	}

	// Record the successful submission in Prometheus.
	jobsSubmittedTotal.WithLabelValues(req.TaskType).Inc()

	c.JSON(http.StatusCreated, gin.H{
		"job_id": jobID,
		"status": "queued",
	})
}

// GetJob handles GET /jobs/:id.
// Returns the full job record including current status.
func (h *Handler) GetJob(c *gin.Context) {
	jobID := c.Param("id")

	var job Job
	var payload, result []byte
	var completedAt sql.NullTime

	err := h.db.QueryRowContext(c.Request.Context(), `
		SELECT id, task_type, status, payload, result,
		       retry_count, created_at, updated_at, completed_at
		FROM jobs
		WHERE id = $1
	`, jobID).Scan(
		&job.ID, &job.TaskType, &job.Status,
		&payload, &result,
		&job.RetryCount, &job.CreatedAt, &job.UpdatedAt, &completedAt,
	)
	if err == sql.ErrNoRows {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch job"})
		return
	}

	if len(payload) > 0 {
		job.Payload = json.RawMessage(payload)
	}
	if len(result) > 0 {
		job.Result = json.RawMessage(result)
	}
	if completedAt.Valid {
		job.CompletedAt = &completedAt.Time
	}

	c.JSON(http.StatusOK, job)
}

// GetJobResult handles GET /jobs/:id/result.
// Returns 202 Accepted if the job is still in progress.
func (h *Handler) GetJobResult(c *gin.Context) {
	jobID := c.Param("id")

	var status string
	var result []byte

	err := h.db.QueryRowContext(c.Request.Context(), `
		SELECT status, result FROM jobs WHERE id = $1
	`, jobID).Scan(&status, &result)
	if err == sql.ErrNoRows {
		c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch job"})
		return
	}

	switch status {
	case "completed", "failed":
		var resultJSON json.RawMessage
		if len(result) > 0 {
			resultJSON = json.RawMessage(result)
		}
		c.JSON(http.StatusOK, gin.H{
			"job_id": jobID,
			"status": status,
			"result": resultJSON,
		})
	default:
		c.JSON(http.StatusAccepted, gin.H{
			"job_id":  jobID,
			"status":  status,
			"message": "job is not yet complete — check back later",
		})
	}
}
