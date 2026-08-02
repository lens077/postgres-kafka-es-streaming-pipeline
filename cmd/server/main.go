package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/elastic/go-elasticsearch/v9"

	"postgres-kafka-es-streaming-pipeline/internal/conf"
	"postgres-kafka-es-streaming-pipeline/internal/es"
	"postgres-kafka-es-streaming-pipeline/internal/kafka"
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
		log.Printf("sync service stopped: %v", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *conf.Config) error {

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
	dependencies := []readiness.Dependency{{
		Name: "Elasticsearch",
		Probe: func(ctx context.Context) error {
			return es.Check(ctx, esClient)
		},
	}}
	if cfg.ReindexMode {
		dependencies = append(dependencies, readiness.Dependency{
			Name: "PostgreSQL",
			Probe: func(ctx context.Context) error {
				return reindex.Check(ctx, cfg)
			},
		})
	}
	if !cfg.ReindexMode || cfg.ReindexThenLive {
		dependencies = append(dependencies, readiness.Dependency{
			Name: "Kafka",
			Probe: func(ctx context.Context) error {
				return kafka.Check(ctx, cfg.KafkaBrokers)
			},
		})
	}
	if err := readiness.WaitForAll(ctx, retryConfig, dependencies...); err != nil {
		return err
	}

	if cfg.ReindexMode {
		log.Println("Reindex mode enabled, starting full reindex...")
		reindexer, err := reindex.NewReindexer(cfg, esClient)
		if err != nil {
			return fmt.Errorf("initialize reindexer: %w", err)
		}

		if err := reindexer.FullReindex(ctx); err != nil {
			reindexer.Close()
			return fmt.Errorf("full reindex: %w", err)
		}
		reindexer.Close()
		log.Println("Full reindex completed successfully")

		// 如果设置了 REINDEX_THEN_LIVE，继续运行实时同步
		if !cfg.ReindexThenLive {
			log.Println("REINDEX_THEN_LIVE=false, exiting after reindex...")
			return nil
		}
		log.Println("REINDEX_THEN_LIVE=true, continuing with live sync...")
	}

	liveTopicsStr := cfg.LiveTopics
	if len(liveTopicsStr) == 0 {
		return fmt.Errorf("no live topics specified, set LIVE_TOPICS environment variable")
	}
	liveTopics := strings.Split(liveTopicsStr, ",")
	log.Printf("Live sync topics: %v", liveTopics)
	return runLiveSync(ctx, cfg, esClient, liveTopics, retryConfig)
}

func runLiveSync(ctx context.Context, cfg *conf.Config, esClient *elasticsearch.TypedClient, topics []string, retryConfig readiness.RetryConfig) error {
	delay := retryConfig.InitialDelay
	for {
		if err := readiness.WaitForAll(ctx, retryConfig,
			readiness.Dependency{
				Name: "Elasticsearch",
				Probe: func(ctx context.Context) error {
					return es.Check(ctx, esClient)
				},
			},
			readiness.Dependency{
				Name: "Kafka",
				Probe: func(ctx context.Context) error {
					return kafka.Check(ctx, cfg.KafkaBrokers)
				},
			},
		); err != nil {
			return err
		}

		indexer, err := es.NewIndexer(esClient)
		if err != nil {
			return fmt.Errorf("initialize indexer: %w", err)
		}
		consumer := kafka.NewConsumer(cfg, topics, indexer)

		log.Println("Sync Service Running...")
		err = consumer.Run(ctx)
		consumer.Close()
		if closeErr := indexer.Close(); closeErr != nil {
			log.Printf("flush indexer: %v", closeErr)
		}
		if ctx.Err() != nil {
			return nil
		}

		log.Printf("Kafka consumer stopped: %v; recreating it in %s", err, delay)
		if err := readiness.Sleep(ctx, delay); err != nil {
			return err
		}
		delay = readiness.NextDelay(delay, retryConfig.MaxDelay)
	}
}
