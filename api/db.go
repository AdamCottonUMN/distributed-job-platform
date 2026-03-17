package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/lib/pq"
)

// InitDB opens a PostgreSQL connection pool and runs auto-migration.
// Retries for up to 60 seconds to handle slow container startup ordering.
func InitDB() *sql.DB {
	dsn := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		getEnv("POSTGRES_HOST", "localhost"),
		getEnv("POSTGRES_PORT", "5432"),
		getEnv("POSTGRES_USER", "jobsuser"),
		getEnv("POSTGRES_PASSWORD", "jobspassword"),
		getEnv("POSTGRES_DB", "jobsdb"),
	)

	var db *sql.DB
	var err error

	for i := 1; i <= 30; i++ {
		db, err = sql.Open("postgres", dsn)
		if err == nil {
			err = db.Ping()
		}
		if err == nil {
			break
		}
		log.Printf("[db] waiting for postgres (attempt %d/30): %v", i, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("[db] failed to connect to postgres after 30 attempts: %v", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := migrate(db); err != nil {
		log.Fatalf("[db] migration failed: %v", err)
	}

	log.Println("[db] connected to PostgreSQL")
	return db
}

// migrate creates the jobs table if it does not exist.
// Safe to call concurrently — uses IF NOT EXISTS guards.
func migrate(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS jobs (
			id           UUID         PRIMARY KEY,
			task_type    TEXT         NOT NULL,
			status       TEXT         NOT NULL DEFAULT 'queued',
			payload      JSONB        NOT NULL DEFAULT '{}',
			result       JSONB,
			retry_count  INTEGER      NOT NULL DEFAULT 0,
			created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			completed_at TIMESTAMPTZ
		);
		CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);
		CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs (created_at DESC);
	`)
	return err
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
