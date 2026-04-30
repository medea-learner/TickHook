# TickHook

[![CI](https://github.com/cr0hn/tickhook/workflows/CI/badge.svg)](https://github.com/cr0hn/tickhook/actions?query=workflow%3ACI)
[![codecov](https://codecov.io/gh/cr0hn/TickHook/graph/badge.svg)](https://codecov.io/gh/cr0hn/TickHook)
[![Go Report Card](https://goreportcard.com/badge/github.com/cr0hn/tickhook)](https://goreportcard.com/report/github.com/cr0hn/tickhook)
[![Go Reference](https://pkg.go.dev/badge/github.com/cr0hn/tickhook.svg)](https://pkg.go.dev/github.com/cr0hn/tickhook)
[![GitHub release](https://img.shields.io/github/v/release/cr0hn/TickHook)](https://github.com/cr0hn/TickHook/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docker Image](https://img.shields.io/badge/docker-ghcr.io%2Fcr0hn%2Ftickhook-blue)](https://github.com/cr0hn/tickhook/pkgs/container/tickhook)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/11698/badge)](https://www.bestpractices.dev/projects/11698)

**Execute HTTP calls at specific times, at scale, without the complexity.**

A self-hosted webhook scheduler. Single binary. Redis backend. Nothing else.

## The Problem

You start with simple needs:

- "Send this email tomorrow at 8:00 AM"
- "Call this endpoint every 6 hours"
- "Fire a reminder in 15 minutes"
- "Refresh this data daily at midnight"

So you use `cron`, a `sleep()`, or poll your database. It works... until it doesn't:

- Users create schedules dynamically (not static cron jobs)
- You need persistence across restarts and deployments
- You want consistent retries with backoff
- You need to avoid hammering external APIs (rate limits)
- You want something simple to operate

**TickHook solves this**: schedule webhooks with an API, and they fire when the time comes.

## What TickHook Is

A service that exposes an API to create scheduled tasks (one-shot or recurring) and executes an HTTP webhook when the time arrives.

![TickHook Flow](docs/img/tickhook-flow.png)

## What TickHook Is NOT

- **Not a workflow engine** — no steps, conditions, or branching
- **Not distributed cron** — no complex cron expressions
- **Not a general job queue** — doesn't execute arbitrary code
- **Not exactly-once** — at-least-once delivery (make receivers idempotent)

TickHook is deliberately small: timestamps, intervals, HTTP. That's it.

## Use Cases

| Scenario | Example |
|----------|---------|
| **Scheduled notifications** | "Send newsletter daily at user's preferred time" |
| **Drip campaigns** | "Email 1 now, Email 2 tomorrow 8 AM, Email 3 in 3 days" |
| **Rate-limited delivery** | "Send 500 emails through Listmonk, one every 20 seconds, without triggering SMTP limits" |
| **Retry failed integrations** | "Webhook failed? Retry in 5 minutes with backoff" |
| **Expirations** | "Revoke access token at midnight" |
| **Reminders** | "Notify user 30 minutes before event" |
| **Periodic syncs** | "Call sync endpoint every hour" |

## Quick Start

### 1. Start Redis

```bash
docker run -d --name redis -p 6379:6379 redis:7-alpine
```

### 2. Run TickHook

```bash
# Docker
docker run -d -p 8080:8080 ghcr.io/cr0hn/tickhook:latest \
  --redis-url redis://host.docker.internal:6379 \
  --auth-token my-secret-token

# Or binary
./tickhook --redis-url redis://localhost:6379 --auth-token my-secret-token
```

### 3. Schedule Your First Webhook

**One-shot** — fires once at a specific time:

```bash
curl -X POST http://localhost:8080/v1/jobs/one-shot \
  -H "Authorization: Bearer my-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "execute_at": "2026-01-15T10:00:00Z",
    "webhook": {
      "url": "https://your-api.com/webhook",
      "method": "POST",
      "headers": {"X-Custom-Header": "my-value"},
      "body": {"event": "reminder", "user_id": 123}
    }
  }'
```

**Recurring** — fires every N milliseconds:

```bash
curl -X POST http://localhost:8080/v1/jobs/recurring \
  -H "Authorization: Bearer my-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "start_at": "2026-01-15T00:00:00Z",
    "interval_ms": 86400000,
    "webhook": {
      "url": "https://your-api.com/daily-sync",
      "method": "POST"
    }
  }'
```

### 4. Manage Jobs

```bash
# Get job status
curl http://localhost:8080/v1/jobs/{job_id} \
  -H "Authorization: Bearer my-secret-token"

# Cancel a job
curl -X DELETE http://localhost:8080/v1/jobs/{job_id} \
  -H "Authorization: Bearer my-secret-token"
```

## Receiving Webhooks

When TickHook fires a webhook, your endpoint receives:

### HTTP Request

```http
POST /your-endpoint HTTP/1.1
Host: your-api.com
Content-Type: application/json
X-Job-Id: 550e8400-e29b-41d4-a716-446655440000
Idempotency-Key: 550e8400-e29b-41d4-a716-446655440000
X-Custom-Header: my-value

{"event": "reminder", "user_id": 123}
```

### What Your Endpoint Receives

| Component | Description |
|-----------|-------------|
| **Method** | The HTTP method you specified (`POST`, `GET`, etc.) |
| **URL** | Your endpoint URL |
| **Headers** | Your custom headers + automatic TickHook headers |
| **Body** | The exact JSON body you provided when creating the job |

### Automatic Headers

TickHook adds these headers to every webhook (cannot be overridden):

| Header | Value | Purpose |
|--------|-------|---------|
| `X-Job-Id` | UUID | Unique job identifier |
| `Idempotency-Key` | UUID (same as X-Job-Id) | For deduplication |
| `Content-Type` | `application/json` | When body is present |

### Example Receiver (Node.js)

```javascript
app.post('/webhook', (req, res) => {
  const jobId = req.headers['x-job-id'];
  const idempotencyKey = req.headers['idempotency-key'];

  // Check if already processed (idempotency)
  if (await alreadyProcessed(idempotencyKey)) {
    return res.status(200).json({ status: 'already_processed' });
  }

  // Process the webhook
  const { event, user_id } = req.body;
  await processEvent(event, user_id);

  // Mark as processed
  await markProcessed(idempotencyKey);

  res.status(200).json({ status: 'ok' });
});
```

### Response Handling

| Your Response | TickHook Action |
|---------------|-----------------|
| 2xx | Success — job completes |
| 5xx, 429 | Retry with exponential backoff |
| 4xx (except 429) | Fail immediately — no retry |
| Timeout / network error | Retry with backoff |

## How It Works

TickHook maintains a time-ordered list of jobs in Redis:

1. **Every 200ms**, it checks: "which jobs are due now?"
2. **Executes them in parallel**, respecting concurrency limits
3. **On success**: one-shot jobs are deleted, recurring jobs schedule the next run
4. **On failure**: retries with exponential backoff

### Job Types

| Type | Behavior |
|------|----------|
| **One-shot** | Executes once, deleted on success, kept on failure for inspection |
| **Recurring** | Executes repeatedly at fixed intervals, always schedules next run |

### Drip Queue (Leaky Bucket)

See the [Drip Queue](#drip-queue) section below for full details on rate-limited, evenly-spaced delivery.

### Retry Logic

Backoff: `base_ms * 2^(attempt-1)` + random jitter (0-250ms), capped at 10 minutes.

### Concurrency Control

TickHook prevents overwhelming external APIs:

- `--max-inflight`: Total concurrent webhooks (default: 200)
- `--max-per-domain`: Per destination domain (default: 5)

---

## Drip Queue

### Feature Overview

The Drip Queue implements a **leaky-bucket** delivery model: instead of firing all pending webhooks at once and hoping the downstream service keeps up, TickHook spaces them out by a fixed `interval`. Every request that joins the same queue takes the next available slot — so a burst of 500 enqueued requests becomes a calm, predictable stream of one call every 20 seconds.

This is particularly useful when calling services with hard rate limits you cannot control, such as:

- **SMTP relays** (Listmonk, Mailgun SMTP, Postmark) that throttle by connections-per-second
- **Third-party REST APIs** that enforce per-minute quotas
- **Webhooks into legacy systems** that cannot handle concurrent load

Because the spacing is enforced server-side, callers can submit requests as fast as they like. TickHook absorbs the burst and releases the work at the pace the downstream service can sustain.

---

### How It Works (Technical)

Slot reservation is handled by an **atomic Redis Lua script** that runs inside a single round-trip. When a request arrives for a named queue, the script:

1. Reads the timestamp of the last reserved slot for that queue.
2. Calculates `next_slot = max(now, last_slot) + interval`.
3. Atomically writes `next_slot` back as the new tail of the queue.
4. Returns `next_slot` as the scheduled execution time for this request.

Because the Lua script executes atomically, two concurrent API requests targeting the same queue will always receive strictly sequential, non-overlapping slots — no race conditions, no double-booking, no locking required on the application side.

---

### API Reference

#### `POST /v1/jobs/drip`

Enqueues a webhook into a named drip queue. The execution time is calculated automatically based on the current queue tail and the requested interval.

**Authentication:** `Authorization: Bearer <token>` (required on all `/v1/` endpoints)

**Request body (JSON):**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `interval` | string | Yes | Minimum gap between consecutive executions. Accepts Go duration strings: `"500ms"`, `"20s"`, `"1m"`, `"2h"`. |
| `queue_name` | string | No | Logical name for the drip queue. Defaults to the hostname extracted from the webhook URL. Use explicit names when you want independent throttling for logically distinct streams (e.g. `"transactional"` vs `"marketing"`). |
| `webhook` | object | Yes | Standard webhook configuration — same fields as one-shot and recurring jobs (`url`, `method`, `headers`, `body`, `timeout_ms`). |

**Response:**

Returns the created job object, including the calculated `execute_at` timestamp showing exactly when this slot will fire.

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "queue_name": "smtp.listmonk.internal",
  "execute_at": "2026-04-30T12:03:00Z",
  "status": "scheduled"
}
```

---

### Example Usage

Enqueue a transactional email notification via Listmonk, throttled to one delivery every 20 seconds:

```bash
curl -X POST http://localhost:8080/v1/jobs/drip \
  -H "Authorization: Bearer my-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "interval": "20s",
    "queue_name": "listmonk-transactional",
    "webhook": {
      "url": "https://listmonk.internal/api/tx",
      "method": "POST",
      "headers": {
        "X-Listmonk-Key": "abc123"
      },
      "body": {
        "subscriber_email": "user@example.com",
        "template_id": 7,
        "data": { "name": "Alice" }
      }
    }
  }'
```

To use **separate throttle budgets** for different email streams, simply use a different `queue_name` for each. The `"marketing"` queue and the `"transactional"` queue each maintain their own independent tail pointer, so they do not share slots or interfere with each other.

---

### Scheduling Logic

The slot for each incoming request is calculated deterministically based on queue state, not on the wall-clock time of receipt:

```
next_slot = max(now_ms, queue_tail_ms) + interval_ms
```

This means:

- **The first request** into an empty queue is scheduled for `now + interval` (fires almost immediately on the next scheduler tick).
- **Subsequent requests** always extend the tail by exactly one `interval`, regardless of when they were submitted.

**Concrete example** with `interval = 20s` and 10 requests submitted simultaneously:

| Request # | Scheduled offset from now |
|-----------|--------------------------|
| 1st | +20s |
| 2nd | +40s |
| 3rd | +60s |
| … | … |
| 10th | +200s |

The 10th request fires at `now + 200s` whether it arrived at the same moment as the 1st or five minutes later — the queue tail is what matters, not the submission time. This guarantee means callers never need to implement their own backpressure or sleep logic; they can enqueue at full speed and trust TickHook to pace delivery correctly.

---

## Installation

### Docker (Recommended)

```bash
docker pull ghcr.io/cr0hn/tickhook:latest
```

### Pre-built Binaries

Download from [GitHub Releases](https://github.com/cr0hn/tickhook/releases):

```bash
# Linux
wget https://github.com/cr0hn/tickhook/releases/latest/download/tickhook-linux-amd64

# macOS
wget https://github.com/cr0hn/tickhook/releases/latest/download/tickhook-darwin-arm64

# Windows
Invoke-WebRequest -Uri https://github.com/cr0hn/tickhook/releases/latest/download/tickhook-windows-amd64.exe -OutFile tickhook.exe
```

### From Source

```bash
git clone https://github.com/cr0hn/tickhook.git
cd tickhook
go build -o tickhook ./cmd/tickhook
```

## Configuration

### CLI Flags

| Flag | Required | Default | Description |
|------|----------|---------|-------------|
| `--redis-url` | Yes | — | Redis connection URL |
| `--auth-token` | Yes | — | Bearer token for API authentication |
| `--bind` | No | `0.0.0.0:8080` | HTTP server bind address |
| `--namespace` | No | `tickhook` | Redis key prefix |
| `--poll-ms` | No | `200` | How often to check for due jobs (ms) |
| `--batch` | No | `200` | Max jobs to fetch per poll |
| `--max-inflight` | No | `200` | Max concurrent webhook executions |
| `--max-per-domain` | No | `5` | Max concurrent per destination domain |
| `--default-timeout-ms` | No | `5000` | Default webhook timeout (ms) |
| `--log-level` | No | `info` | Log verbosity (debug, info, warn, error) |

### Docker Compose Example

```yaml
version: '3.8'
services:
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  tickhook:
    image: ghcr.io/cr0hn/tickhook:latest
    ports:
      - "8080:8080"
    command: >
      --redis-url redis://redis:6379
      --auth-token your-secret-token
      --max-inflight 500
      --max-per-domain 10
    depends_on:
      - redis
```

## Performance

<p align="center">
  <img src="docs/img/performance_overview.png" alt="Performance Overview" width="800"/>
</p>

| Metric | Value |
|--------|-------|
| Binary size | 6.2 MB |
| Memory (idle) | ~8 MB |
| Memory (under load) | ~17 MB |
| API throughput | 46,000 req/s |
| Job creation rate | 20,000 req/s |

## Guarantees and Limitations

### What TickHook Guarantees

- **Persistence**: Jobs survive process restarts (stored in Redis)
- **Retries**: Failed webhooks retry with exponential backoff
- **Concurrency control**: Won't overwhelm your targets

### V1 Limitations

- **Single consumer**: One process instance (no HA yet)
- **At-least-once**: Webhooks may fire more than once — receivers must be idempotent
- **No cron expressions**: Only fixed intervals (every N ms)
- **UTC only**: All times in UTC, handle timezone conversion client-side
- **Crash window**: If the process dies between claiming and executing a job, that job may be lost

### V2 Roadmap

- High availability with lease-based job claiming
- Prometheus metrics endpoint
- Multiple consumer support

## API Reference

All endpoints require `Authorization: Bearer <token>`.

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/v1/jobs/one-shot` | Create one-shot job |
| POST | `/v1/jobs/recurring` | Create recurring job |
| POST | `/v1/jobs/drip` | Enqueue into a rate-limited drip queue |
| GET | `/v1/jobs/{job_id}` | Get job details |
| DELETE | `/v1/jobs/{job_id}` | Cancel/delete job |
| GET | `/health` | Health check (no auth) |

See the [Drip Queue](#drip-queue) section for full drip queue documentation, and [docs/API.md](docs/API.md) for complete request/response examples of all endpoints.

## Documentation

- [API Reference](docs/API.md) — Complete endpoint documentation
- [OpenAPI Spec](docs/openapi.yaml) — OpenAPI 3.1 specification (Swagger/Postman compatible)
- [Architecture](docs/ARCHITECTURE.md) — System design and internals
- [Deployment](docs/DEPLOYMENT.md) — Docker, Kubernetes, systemd guides
- [Internals](docs/INTERNALS.md) — Redis data model, execution details

## Why Not Just Use...

### Cron?

Cron works for static, hand-defined jobs. TickHook handles dynamic, user-created schedules at scale with retries and concurrency control.

### Postgres polling?

Works initially, but contention grows with scale. Redis ZSET provides efficient time-based queries with minimal overhead.

### Celery/Sidekiq?

Those are general job queues requiring workers that execute code. TickHook only fires HTTP — your code runs on the receiving end.

## License

MIT License. See [LICENSE](LICENSE).
