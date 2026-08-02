package readiness

import (
	"context"
	"fmt"
	"log"
	"time"
)

type Probe func(context.Context) error

type Dependency struct {
	Name  string
	Probe Probe
}

type RetryConfig struct {
	InitialDelay time.Duration
	MaxDelay     time.Duration
	ProbeTimeout time.Duration
}

// WaitForAll waits for each dependency without letting a temporary outage end the process.
func WaitForAll(ctx context.Context, config RetryConfig, dependencies ...Dependency) error {
	for _, dependency := range dependencies {
		if dependency.Name == "" {
			return fmt.Errorf("dependency name is required")
		}
		if dependency.Probe == nil {
			return fmt.Errorf("dependency %q probe is required", dependency.Name)
		}
		if err := Wait(ctx, dependency.Name, config, dependency.Probe); err != nil {
			return err
		}
	}
	return nil
}

// Wait retries forever with capped exponential backoff until a dependency is ready or shutdown starts.
func Wait(ctx context.Context, name string, config RetryConfig, probe Probe) error {
	if err := validateConfig(config); err != nil {
		return err
	}

	delay := config.InitialDelay
	for attempt := 1; ; attempt++ {
		probeCtx, cancel := context.WithTimeout(ctx, config.ProbeTimeout)
		err := probe(probeCtx)
		cancel()
		if err == nil {
			log.Printf("%s is ready", name)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		log.Printf("%s is not ready (attempt %d): %v; retrying in %s", name, attempt, err, delay)
		if err := Sleep(ctx, delay); err != nil {
			return err
		}
		delay = NextDelay(delay, config.MaxDelay)
	}
}

func Sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func NextDelay(current, max time.Duration) time.Duration {
	if current >= max {
		return max
	}
	if current > max/2 {
		return max
	}
	return current * 2
}

func validateConfig(config RetryConfig) error {
	if config.InitialDelay <= 0 {
		return fmt.Errorf("dependency retry initial delay must be positive")
	}
	if config.MaxDelay < config.InitialDelay {
		return fmt.Errorf("dependency retry max delay must be at least the initial delay")
	}
	if config.ProbeTimeout <= 0 {
		return fmt.Errorf("dependency probe timeout must be positive")
	}
	return nil
}
