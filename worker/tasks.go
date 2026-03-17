package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// ExecuteTask dispatches a job to the appropriate task handler.
// Returns the result as an interface{} (serialised to JSONB by the caller)
// or an error (triggers retry logic).
func ExecuteTask(_ context.Context, taskType string, payload json.RawMessage) (interface{}, error) {
	switch taskType {
	case "fibonacci":
		return runFibonacci(payload)
	case "transform_json":
		return runTransformJSON(payload)
	default:
		// Unknown task type is a permanent failure — no point retrying.
		return nil, fmt.Errorf("unknown task_type %q", taskType)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Task 1: fibonacci  (CPU-bound)
// ─────────────────────────────────────────────────────────────────────────────

type fibInput struct {
	N int `json:"n"`
}

// runFibonacci computes the Nth Fibonacci number using an iterative algorithm.
// Input:  {"n": 40}
// Output: {"task":"fibonacci","input":40,"result":102334155,"computed_at":"..."}
func runFibonacci(payload json.RawMessage) (interface{}, error) {
	var in fibInput
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, fmt.Errorf("fibonacci: invalid payload: %w", err)
	}
	if in.N < 0 {
		return nil, fmt.Errorf("fibonacci: n must be >= 0, got %d", in.N)
	}
	// fib(93) is the largest value that fits in int64.
	if in.N > 93 {
		return nil, fmt.Errorf("fibonacci: n must be <= 93, got %d", in.N)
	}

	result := fibIterative(in.N)

	return map[string]interface{}{
		"task":        "fibonacci",
		"input":       in.N,
		"result":      result,
		"computed_at": time.Now().UTC().Format(time.RFC3339),
	}, nil
}

// fibIterative computes Fib(n) in O(n) time and O(1) space.
func fibIterative(n int) int64 {
	if n <= 1 {
		return int64(n)
	}
	a, b := int64(0), int64(1)
	for i := 2; i <= n; i++ {
		a, b = b, a+b
	}
	return b
}

// ─────────────────────────────────────────────────────────────────────────────
// Task 2: transform_json  (data-bound)
// ─────────────────────────────────────────────────────────────────────────────

type transformInput struct {
	Data map[string]interface{} `json:"data"`
}

// runTransformJSON uppercases all string values in the input data map (recursively).
// Input:  {"data": {"name": "alice", "city": "boston", "meta": {"tag": "go"}}}
// Output: {"task":"transform_json","original":{...},"transformed":{...},"key_count":3,"processed_at":"..."}
func runTransformJSON(payload json.RawMessage) (interface{}, error) {
	var in transformInput
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, fmt.Errorf("transform_json: invalid payload: %w", err)
	}
	if in.Data == nil {
		return nil, fmt.Errorf("transform_json: payload must contain a 'data' object")
	}

	transformed := uppercaseStrings(in.Data)

	return map[string]interface{}{
		"task":         "transform_json",
		"original":     in.Data,
		"transformed":  transformed,
		"key_count":    len(in.Data),
		"processed_at": time.Now().UTC().Format(time.RFC3339),
	}, nil
}

// uppercaseStrings recursively upper-cases all string values in a map.
// Non-string values (numbers, booleans, nested maps) are passed through unchanged.
func uppercaseStrings(m map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		switch val := v.(type) {
		case string:
			out[k] = strings.ToUpper(val)
		case map[string]interface{}:
			out[k] = uppercaseStrings(val)
		default:
			out[k] = val
		}
	}
	return out
}
