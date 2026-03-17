# distributed-job-platform

A distributed asynchronous job processing platform built with Go, Redis Streams, and PostgreSQL. Clients submit jobs through a REST API, which are queued and picked up by a horizontally scalable worker pool. Includes full observability via Prometheus and Grafana, and automatic worker autoscaling via KEDA.

![distributed-job-platform](newheader.png)

## Stack

| Component | Technology |
|-----------|-----------|
| API | Go 1.22 + Gin |
| Queue | Redis 7 Streams (XADD / XREADGROUP / XACK) |
| Workers | Go 1.22, goroutine pool per pod |
| Database | PostgreSQL 16 |
| Containers | Docker, multi-stage builds |
| Orchestration | Kubernetes (Minikube / Kind) |
| Autoscaling | KEDA - scales workers based on stream pending entry count |
| Observability | Prometheus + Grafana |

## How it works

A client submits a job via `POST /jobs`. The API writes the job record to PostgreSQL and adds the job ID to a Redis Stream. Worker pods consume from the stream using a consumer group, which guarantees each job is delivered to exactly one worker. The worker fetches the full job record, executes the task, stores the result, and acknowledges the message. If a worker crashes mid-job, a background reaper reclaims unacknowledged messages after two minutes and reprocesses them. Failed jobs are automatically retried up to three times before being marked as permanently failed.

## Project Structure

```
.
├── api/                    # REST API service
│   ├── main.go
│   ├── handlers.go
│   ├── metrics.go
│   ├── db.go
│   ├── queue.go
│   └── go.mod
├── worker/                 # Job consumer service
│   ├── main.go
│   ├── worker.go
│   ├── tasks.go
│   ├── metrics.go
│   ├── db.go
│   ├── queue.go
│   └── go.mod
├── db/
│   └── schema.sql
├── docker/
│   ├── Dockerfile.api
│   └── Dockerfile.worker
├── k8s/
│   ├── configmap.yaml
│   ├── secret.yaml
│   ├── redis-deployment.yaml
│   ├── postgres-deployment.yaml
│   ├── api-deployment.yaml
│   ├── worker-deployment.yaml
│   └── keda-scaledobject.yaml
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/provisioning/
└── docker-compose.yml
```

## Prerequisites

| Tool | Version |
|------|---------|
| Docker | 24+ |
| docker-compose | v2 |
| Go | 1.22+ (optional, for local dev) |
| kubectl | 1.28+ |
| Minikube | 1.32+ |

---

## Quick Start — Docker Compose

```bash
docker-compose up --build
```

Once running:
- API: `http://localhost:8080`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (admin / admin)

The **Job Platform** dashboard loads automatically in Grafana.

### Submit a job

```bash
curl -s -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type": "fibonacci", "payload": {"n": 40}}' | jq .
```

```json
{"job_id": "550e8400-e29b-41d4-a716-446655440000", "status": "queued"}
```

### Check status and result

```bash
JOB_ID="550e8400-e29b-41d4-a716-446655440000"

curl -s http://localhost:8080/jobs/$JOB_ID | jq .
curl -s http://localhost:8080/jobs/$JOB_ID/result | jq .
```

The result endpoint returns `202` while the job is in progress and `200` once complete.

### Scale workers

```bash
docker-compose up --scale worker=5
```

### Tear down

```bash
docker-compose down -v
```

---

## Kubernetes Deployment (Minikube)

### 1. Start Minikube

```bash
minikube start --cpus=4 --memory=4g
```

### 2. Build images into Minikube's Docker daemon

```bash
eval $(minikube docker-env)

docker build -t distributed-jobs-api:latest    -f docker/Dockerfile.api    .
docker build -t distributed-jobs-worker:latest -f docker/Dockerfile.worker .
```

### 3. Apply manifests

```bash
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml
kubectl apply -f k8s/redis-deployment.yaml
kubectl apply -f k8s/postgres-deployment.yaml

kubectl wait --for=condition=ready pod -l app=postgres --timeout=120s
kubectl wait --for=condition=ready pod -l app=redis    --timeout=60s

kubectl apply -f k8s/api-deployment.yaml
kubectl apply -f k8s/worker-deployment.yaml

kubectl get pods -w
```

### 4. Access the API

```bash
API_URL=$(minikube service api --url)
curl $API_URL/health
```

### 5. Scale workers manually

```bash
kubectl scale deployment worker --replicas=5
kubectl get pods -l app=worker -w
```

### 6. Autoscaling with KEDA

Install KEDA, then apply the ScaledObject. Workers will scale automatically based on the number of pending jobs in the Redis Stream.

```bash
kubectl apply --server-side \
  -f https://github.com/kedacore/keda/releases/download/v2.14.0/keda-2.14.0.yaml

kubectl apply -f k8s/keda-scaledobject.yaml
```

KEDA targets 5 pending entries per worker replica, scaling between 1 and 20 pods.

### 7. Tear down

```bash
kubectl delete -f k8s/
```

---

## Kubernetes Deployment (Kind)

```bash
kind create cluster --name job-platform

docker build -t distributed-jobs-api:latest    -f docker/Dockerfile.api    .
docker build -t distributed-jobs-worker:latest -f docker/Dockerfile.worker .

kind load docker-image distributed-jobs-api:latest    --name job-platform
kind load docker-image distributed-jobs-worker:latest --name job-platform

kubectl apply -f k8s/
kubectl port-forward service/api 8080:80
```

---

## API Reference

### `POST /jobs`

Submit a job for asynchronous processing.

```json
{
  "task_type": "fibonacci",
  "payload": { "n": 40 }
}
```

**201 Created**
```json
{"job_id": "...", "status": "queued"}
```

### `GET /jobs/:id`

Returns the full job record including current status, payload, result, retry count, and timestamps.

### `GET /jobs/:id/result`

Returns the result when complete. Returns `202` while the job is still queued or running.

### `GET /health`

Returns `200` if PostgreSQL and Redis are reachable. Used by Kubernetes readiness and liveness probes.

### `GET /metrics`

Prometheus scrape endpoint.

---

## Task Types

### `fibonacci`

Computes the Nth Fibonacci number iteratively. Accepts `n` between `0` and `93`.

```json
{"task_type": "fibonacci", "payload": {"n": 40}}
```

### `transform_json`

Recursively uppercases all string values in the input map.

```json
{"task_type": "transform_json", "payload": {"data": {"name": "alice", "city": "boston"}}}
```

---

## Configuration

All services are configured via environment variables.

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_HOST` | `localhost` | PostgreSQL hostname |
| `POSTGRES_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_USER` | `jobsuser` | PostgreSQL username |
| `POSTGRES_PASSWORD` | `jobspassword` | PostgreSQL password |
| `POSTGRES_DB` | `jobsdb` | PostgreSQL database name |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `PORT` | `8080` | API listen port |
| `WORKER_CONCURRENCY` | `1` | Goroutines per worker pod |
| `METRICS_PORT` | `9091` | Worker metrics port |

---

## Local Development

Run infrastructure via Compose, then run services directly:

```bash
docker-compose up postgres redis -d

# API
cd api && POSTGRES_HOST=localhost REDIS_ADDR=localhost:6379 go run .

# Worker
cd worker && POSTGRES_HOST=localhost REDIS_ADDR=localhost:6379 go run .
```

Query the database directly:

```bash
docker-compose exec postgres psql -U jobsuser -d jobsdb -c \
  "SELECT status, count(*) FROM jobs GROUP BY status;"
```

---

## License

MIT — see [LICENSE](LICENSE).
