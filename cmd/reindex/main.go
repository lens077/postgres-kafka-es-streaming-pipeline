package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/elastic/go-elasticsearch/v9"

	"postgres-kafka-es-streaming-pipeline/internal/conf"
	"postgres-kafka-es-streaming-pipeline/internal/es"
	"postgres-kafka-es-streaming-pipeline/internal/readiness"
	"postgres-kafka-es-streaming-pipeline/internal/reindex"
)

func main() {
	cfg, err := conf.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("reindex job failed: %v", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *conf.Config) error {
	if cfg.ReindexTopics == "" {
		return fmt.Errorf("REINDEX_TOPICS is required")
	}

	esClient, err := elasticsearch.NewTypedClient(elasticsearch.Config{
		Addresses: cfg.ESAddresses,
		Username:  cfg.ESUsername,
		Password:  cfg.ESPassword,
	})
	if err != nil {
		return fmt.Errorf("initialize Elasticsearch client: %w", err)
	}

	retryConfig := readiness.RetryConfig{
		InitialDelay: cfg.DependencyRetryInitialDelay,
		MaxDelay:     cfg.DependencyRetryMaxDelay,
		ProbeTimeout: cfg.DependencyProbeTimeout,
	}
	if err := readiness.WaitForAll(ctx, retryConfig,
		readiness.Dependency{Name: "Elasticsearch", Probe: func(ctx context.Context) error {
			return es.Check(ctx, esClient)
		}},
		readiness.Dependency{Name: "PostgreSQL", Probe: func(ctx context.Context) error {
			return reindex.Check(ctx, cfg)
		}},
	); err != nil {
		return err
	}

	reindexer, err := reindex.NewReindexer(cfg, esClient)
	if err != nil {
		return fmt.Errorf("initialize reindexer: %w", err)
	}
	if err := reindexer.FullReindex(ctx); err != nil {
		_ = reindexer.Close()
		return fmt.Errorf("full reindex: %w", err)
	}
	if err := reindexer.Close(); err != nil {
		return fmt.Errorf("close reindexer: %w", err)
	}
	return nil
}
