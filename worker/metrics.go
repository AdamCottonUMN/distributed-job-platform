package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// jobsProcessedTotal counts completed job executions by task type and outcome.
	// outcome values: "completed", "retried", "failed"
	jobsProcessedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "jobs_processed_total",
		Help: "Total jobs processed, labelled by task type and outcome.",
	}, []string{"task_type", "outcome"})

	// jobDuration records how long task execution takes (not including DB overhead).
	jobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "job_processing_duration_seconds",
		Help: "Time spent executing the task function (not including queue/DB overhead).",
		Buckets: []float64{
			0.001, 0.005, 0.01, 0.025, 0.05,
			0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
		},
	}, []string{"task_type"})

	// queueDepth is the current number of pending (unACKed) messages in the
	// Redis Stream consumer group. Updated periodically by the reclaim loop.
	queueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "queue_pending_messages",
		Help: "Current number of unACKed messages in the Redis Stream consumer group.",
	})
)
