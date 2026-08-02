package readiness

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestWaitForAllRetriesDelayedDependencies(t *testing.T) {
	config := RetryConfig{
		InitialDelay: time.Millisecond,
		MaxDelay:     2 * time.Millisecond,
		ProbeTimeout: time.Second,
	}

	var elasticsearchAttempts int
	var kafkaAttempts int
	err := WaitForAll(context.Background(), config,
		Dependency{
			Name: "Elasticsearch",
			Probe: func(context.Context) error {
				elasticsearchAttempts++
				if elasticsearchAttempts < 3 {
					return fmt.Errorf("connection refused")
				}
				return nil
			},
		},
		Dependency{
			Name: "Kafka",
			Probe: func(context.Context) error {
				kafkaAttempts++
				if kafkaAttempts < 2 {
					return fmt.Errorf("broker unavailable")
				}
				return nil
			},
		},
	)
	if err != nil {
		t.Fatalf("WaitForAll() error = %v", err)
	}
	if elasticsearchAttempts != 3 {
		t.Fatalf("Elasticsearch probe attempts = %d, want 3", elasticsearchAttempts)
	}
	if kafkaAttempts != 2 {
		t.Fatalf("Kafka probe attempts = %d, want 2", kafkaAttempts)
	}
}

func TestWaitStopsWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()

	err := Wait(ctx, "Kafka", RetryConfig{
		InitialDelay: 10 * time.Millisecond,
		MaxDelay:     10 * time.Millisecond,
		ProbeTimeout: time.Second,
	}, func(context.Context) error {
		return errors.New("broker unavailable")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait() error = %v, want context deadline exceeded", err)
	}
}

func TestNextDelayCapsAtMaximum(t *testing.T) {
	if got := NextDelay(4*time.Second, 5*time.Second); got != 5*time.Second {
		t.Fatalf("NextDelay() = %s, want 5s", got)
	}
}
