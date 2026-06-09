package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/elastic/go-elasticsearch/v9"

	"postgres-kafka-es-streaming-pipeline/internal/conf"
	"postgres-kafka-es-streaming-pipeline/internal/es"
	"postgres-kafka-es-streaming-pipeline/internal/kafka"
	"postgres-kafka-es-streaming-pipeline/internal/reindex"
)

func main() {
	cfg, _ := conf.Load()

	esClient, err := elasticsearch.NewTypedClient(elasticsearch.Config{
		Addresses: cfg.ESAddresses,
		Username:  cfg.ESUsername,
		Password:  cfg.ESPassword,
	})
	if err != nil {
		log.Fatalf("ES Init Error: %v", err)
	}

	if cfg.ReindexMode {
		log.Println("Reindex mode enabled, starting full reindex...")
		reindexer, err := reindex.NewReindexer(cfg, esClient)
		if err != nil {
			log.Fatalf("Reindexer Init Error: %v", err)
		}
		defer reindexer.Close()

		if err := reindexer.FullReindex(context.Background()); err != nil {
			log.Fatalf("Full reindex failed: %v", err)
		}
		log.Println("Full reindex completed successfully")

		// 如果设置了 REINDEX_THEN_LIVE，继续运行实时同步
		if !cfg.ReindexThenLive {
			log.Println("REINDEX_THEN_LIVE=false, exiting after reindex...")
			return
		}
		log.Println("REINDEX_THEN_LIVE=true, continuing with live sync...")
	}

	// 实时同步模式或 REINDEX_THEN_LIVE 模式
	indexer, err := es.NewIndexer(esClient)
	if err != nil {
		log.Fatalf("Indexer Init Error: %v", err)
	}

	// 使用 LiveTopics 配置实时同步的 Kafka Topic
	liveTopicsStr := cfg.LiveTopics
	if len(liveTopicsStr) == 0 {
		log.Fatal("No live topics specified, set LIVE_TOPICS environment variable")
	}
	liveTopics := strings.Split(liveTopicsStr, ",")
	log.Printf("Live sync topics: %v", liveTopics)
	consumer := kafka.NewConsumer(cfg, liveTopics, indexer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
		<-stop
		cancel()
	}()

	log.Println("Sync Service Running...")
	if err := consumer.Run(ctx); err != nil {
		log.Printf("Execution stopped: %v", err)
	}

	log.Println("Shutting down and flushing buffer...")
	indexer.Close()
}
