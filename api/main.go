package main

import (
	"log"
	"os"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	db := InitDB()
	defer db.Close()

	rdb := NewRedisClient()
	defer rdb.Close()

	h := &Handler{db: db, rdb: rdb}

	// Use gin.New() instead of gin.Default() so we can control middleware order.
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(MetricsMiddleware()) // records http_requests_total + http_request_duration_seconds

	// Prometheus scrape endpoint — Prometheus polls this every 15s.
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/health", h.Health)
	r.POST("/jobs", h.SubmitJob)
	r.GET("/jobs/:id", h.GetJob)
	r.GET("/jobs/:id/result", h.GetJobResult)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("API server listening on :%s", port)
	if err := r.Run(":" + port); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
