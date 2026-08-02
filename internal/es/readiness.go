package es

import (
	"context"
	"fmt"

	"github.com/elastic/go-elasticsearch/v9"
)

func Check(ctx context.Context, client *elasticsearch.TypedClient) error {
	if client == nil {
		return fmt.Errorf("elasticsearch client is nil")
	}
	if _, err := client.Info().Do(ctx); err != nil {
		return fmt.Errorf("elasticsearch info request: %w", err)
	}
	return nil
}
