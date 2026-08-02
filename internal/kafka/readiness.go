package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"

	segmentkafka "github.com/segmentio/kafka-go"
)

// Check verifies that at least one configured broker can answer a metadata request.
func Check(ctx context.Context, brokers []string) error {
	var probeErrors []error
	for _, broker := range brokers {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			continue
		}

		conn, err := segmentkafka.DialContext(ctx, "tcp", broker)
		if err == nil {
			_, err = conn.Brokers()
			closeErr := conn.Close()
			if err == nil && closeErr == nil {
				return nil
			}
			if err == nil {
				err = closeErr
			}
		}
		probeErrors = append(probeErrors, fmt.Errorf("broker %s: %w", broker, err))
	}

	if len(probeErrors) == 0 {
		return fmt.Errorf("no Kafka brokers configured")
	}
	return fmt.Errorf("no Kafka brokers are ready: %w", errors.Join(probeErrors...))
}
