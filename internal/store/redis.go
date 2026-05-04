// Package store implements Redis storage for TickHook.
// PRD Reference: Section 8 - Redis Data Model
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/cr0hn/tickhook/internal/model"
)

// dripSlotScript atomically advances a drip-queue's tail pointer and returns
// the reserved slot for the incoming job.
//
// KEYS[1] – the tail key  (e.g. "tickhook:drip:tail:<queueName>")
// ARGV[1] – current time in milliseconds (now_ms)
// ARGV[2] – minimum spacing between jobs in milliseconds (interval_ms)
//
// Slot formula: max(now, tail) + interval
//
// "tail" is the scheduled fire time of the last job in the queue.
// If the queue is empty (no tail key), tail is initialised to now so that
// the first job fires at now + interval (not immediately).
// If the queue is idle (tail is in the past), max(now, tail) = now,
// so the job fires at now + interval regardless of the stale tail.
var dripSlotScript = redis.NewScript(`
local tail_key = KEYS[1]
local now_ms   = tonumber(ARGV[1])
local interval = tonumber(ARGV[2])

local current = redis.call('GET', tail_key)
local tail
if current == false then
    -- Fresh queue: initialise tail to now so the first job fires at now+interval.
    tail = now_ms
else
    tail = tonumber(current)
end

local slot = math.max(now_ms, tail) + interval
redis.call('SET', tail_key, slot)
return slot
`)

// ErrJobNotFound is returned when a job is not found.
var ErrJobNotFound = errors.New("job not found")

// RedisStore implements the Store interface using Redis.
type RedisStore struct {
	client    *redis.Client
	namespace string
}

// NewRedisStore creates a new Redis store.
func NewRedisStore(redisURL, namespace string) (*RedisStore, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("invalid redis URL: %w", err)
	}

	client := redis.NewClient(opts)

	return &RedisStore{
		client:    client,
		namespace: namespace,
	}, nil
}

// schedulesKey returns the key for the schedules ZSET.
func (s *RedisStore) schedulesKey() string {
	return fmt.Sprintf("%s:schedules", s.namespace)
}

// jobKey returns the key for a job hash.
func (s *RedisStore) jobKey(jobID string) string {
	return fmt.Sprintf("%s:job:%s", s.namespace, jobID)
}

// CreateJob stores a new job and adds it to the schedule.
func (s *RedisStore) CreateJob(ctx context.Context, job *model.Job) error {
	jobData, err := s.serializeJob(job)
	if err != nil {
		return fmt.Errorf("failed to serialize job: %w", err)
	}

	pipe := s.client.TxPipeline()

	// Store job hash
	pipe.HSet(ctx, s.jobKey(job.ID), jobData)

	// Add to schedule ZSET
	pipe.ZAdd(ctx, s.schedulesKey(), redis.Z{
		Score:  float64(job.DueAtMs),
		Member: job.ID,
	})

	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to create job: %w", err)
	}

	return nil
}

// GetJob retrieves a job by ID.
func (s *RedisStore) GetJob(ctx context.Context, jobID string) (*model.Job, error) {
	data, err := s.client.HGetAll(ctx, s.jobKey(jobID)).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get job: %w", err)
	}

	if len(data) == 0 {
		return nil, ErrJobNotFound
	}

	return s.deserializeJob(data)
}

// UpdateJob updates an existing job.
func (s *RedisStore) UpdateJob(ctx context.Context, job *model.Job) error {
	jobData, err := s.serializeJob(job)
	if err != nil {
		return fmt.Errorf("failed to serialize job: %w", err)
	}

	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, s.jobKey(job.ID), jobData)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to update job: %w", err)
	}

	return nil
}

// DeleteJob removes a job from storage and schedule.
func (s *RedisStore) DeleteJob(ctx context.Context, jobID string) error {
	pipe := s.client.TxPipeline()
	pipe.Del(ctx, s.jobKey(jobID))
	pipe.ZRem(ctx, s.schedulesKey(), jobID)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to delete job: %w", err)
	}
	return nil
}

// GetDueJobs fetches jobs that are due for execution.
func (s *RedisStore) GetDueJobs(ctx context.Context, nowMs int64, limit int) ([]string, error) {
	result, err := s.client.ZRangeByScore(ctx, s.schedulesKey(), &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(nowMs, 10),
		Count: int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get due jobs: %w", err)
	}
	return result, nil
}

// RemoveFromSchedule removes a job from the schedule ZSET.
func (s *RedisStore) RemoveFromSchedule(ctx context.Context, jobID string) error {
	err := s.client.ZRem(ctx, s.schedulesKey(), jobID).Err()
	if err != nil {
		return fmt.Errorf("failed to remove from schedule: %w", err)
	}
	return nil
}

// AddToSchedule adds a job to the schedule ZSET with the given due time.
func (s *RedisStore) AddToSchedule(ctx context.Context, jobID string, dueAtMs int64) error {
	err := s.client.ZAdd(ctx, s.schedulesKey(), redis.Z{
		Score:  float64(dueAtMs),
		Member: jobID,
	}).Err()
	if err != nil {
		return fmt.Errorf("failed to add to schedule: %w", err)
	}
	return nil
}

// dripTailKey returns the Redis key that tracks the latest reserved slot for
// a drip queue. Format: "<namespace>:drip:tail:<queueName>"
func (s *RedisStore) dripTailKey(queueName string) string {
	return fmt.Sprintf("%s:drip:tail:%s", s.namespace, queueName)
}

// EnqueueDripJob implements Store.EnqueueDripJob.
// It runs the dripSlotScript to atomically compute and reserve the next slot,
// then stores the job hash and schedules it in the ZSET in a single pipeline.
//
// Slot formula: max(now, queue_tail) + interval
// Each job fires `interval` after the previous job in the queue (or after now
// if the queue is idle), not `interval` after its own submission time.
func (s *RedisStore) EnqueueDripJob(ctx context.Context, job *model.Job, queueName string, intervalMs int64) error {
	nowMs := time.Now().UTC().UnixMilli()

	// Atomically advance the queue tail and obtain this job's firing slot.
	slotRaw, err := dripSlotScript.Run(
		ctx, s.client,
		[]string{s.dripTailKey(queueName)},
		nowMs,
		intervalMs,
	).Int64()
	if err != nil {
		return fmt.Errorf("failed to reserve drip slot: %w", err)
	}

	// Stamp the job with the reserved slot.
	job.DueAtMs = slotRaw

	// Persist the job and add it to the schedule atomically.
	jobData, err := s.serializeJob(job)
	if err != nil {
		return fmt.Errorf("failed to serialize drip job: %w", err)
	}

	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, s.jobKey(job.ID), jobData)
	pipe.ZAdd(ctx, s.schedulesKey(), redis.Z{
		Score:  float64(slotRaw),
		Member: job.ID,
	})
	if _, err = pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to store drip job: %w", err)
	}

	return nil
}

// Close closes the Redis connection.
func (s *RedisStore) Close() error {
	return s.client.Close()
}

// Ping checks if Redis is reachable.
func (s *RedisStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

// serializeJob converts a Job to a map for Redis HSET.
func (s *RedisStore) serializeJob(job *model.Job) (map[string]any, error) {
	data := map[string]any{
		"id":              job.ID,
		"type":            string(job.Type),
		"due_at_ms":       strconv.FormatInt(job.DueAtMs, 10),
		"attempt":         strconv.Itoa(job.Attempt),
		"max_attempts":    strconv.Itoa(job.MaxAttempts),
		"backoff_base_ms": strconv.FormatInt(job.BackoffBaseMs, 10),
		"url":             job.URL,
		"method":          job.Method,
		"timeout_ms":      strconv.Itoa(job.TimeoutMs),
		"created_at_ms":   strconv.FormatInt(job.CreatedAtMs, 10),
		"updated_at_ms":   strconv.FormatInt(job.UpdatedAtMs, 10),
		"status":          string(job.Status),
	}

	if job.IntervalMs > 0 {
		data["interval_ms"] = strconv.FormatInt(job.IntervalMs, 10)
	}

	if job.QueueName != "" {
		data["queue_name"] = job.QueueName
	}

	if job.Headers != nil {
		headersJSON, err := json.Marshal(job.Headers)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal headers: %w", err)
		}
		data["headers_json"] = string(headersJSON)
	}

	if job.Body != nil {
		bodyJSON, err := json.Marshal(job.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal body: %w", err)
		}
		data["body_json"] = string(bodyJSON)
	}

	if job.LastError != "" {
		data["last_error"] = job.LastError
	}

	if job.LastHTTPCode != 0 {
		data["last_http_code"] = strconv.Itoa(job.LastHTTPCode)
	}

	return data, nil
}

// deserializeJob converts a Redis hash map to a Job.
func (s *RedisStore) deserializeJob(data map[string]string) (*model.Job, error) {
	job := &model.Job{}

	job.ID = data["id"]
	job.Type = model.JobType(data["type"])

	var err error
	job.DueAtMs, err = strconv.ParseInt(data["due_at_ms"], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid due_at_ms: %w", err)
	}

	job.Attempt, err = strconv.Atoi(data["attempt"])
	if err != nil {
		return nil, fmt.Errorf("invalid attempt: %w", err)
	}

	job.MaxAttempts, err = strconv.Atoi(data["max_attempts"])
	if err != nil {
		return nil, fmt.Errorf("invalid max_attempts: %w", err)
	}

	job.BackoffBaseMs, err = strconv.ParseInt(data["backoff_base_ms"], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid backoff_base_ms: %w", err)
	}

	job.URL = data["url"]
	job.Method = data["method"]

	job.TimeoutMs, err = strconv.Atoi(data["timeout_ms"])
	if err != nil {
		return nil, fmt.Errorf("invalid timeout_ms: %w", err)
	}

	job.CreatedAtMs, err = strconv.ParseInt(data["created_at_ms"], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid created_at_ms: %w", err)
	}

	job.UpdatedAtMs, err = strconv.ParseInt(data["updated_at_ms"], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid updated_at_ms: %w", err)
	}

	job.Status = model.JobStatus(data["status"])

	if intervalStr, ok := data["interval_ms"]; ok && intervalStr != "" {
		job.IntervalMs, err = strconv.ParseInt(intervalStr, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid interval_ms: %w", err)
		}
	}

	if queueName, ok := data["queue_name"]; ok && queueName != "" {
		job.QueueName = queueName
	}

	if headersJSON, ok := data["headers_json"]; ok && headersJSON != "" {
		if err := json.Unmarshal([]byte(headersJSON), &job.Headers); err != nil {
			return nil, fmt.Errorf("invalid headers_json: %w", err)
		}
	}

	if bodyJSON, ok := data["body_json"]; ok && bodyJSON != "" {
		if err := json.Unmarshal([]byte(bodyJSON), &job.Body); err != nil {
			return nil, fmt.Errorf("invalid body_json: %w", err)
		}
	}

	job.LastError = data["last_error"]

	if lastHTTPCodeStr, ok := data["last_http_code"]; ok && lastHTTPCodeStr != "" {
		job.LastHTTPCode, err = strconv.Atoi(lastHTTPCodeStr)
		if err != nil {
			return nil, fmt.Errorf("invalid last_http_code: %w", err)
		}
	}

	return job, nil
}
