package conf

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	KafkaBrokers []string
	KafkaGroupID string
	// KafkaTopicPrefix 用于过滤和处理 Topic 名，例如 "ecommerce_cdc."
	KafkaTopicPrefix string

	ESAddresses []string
	ESUsername  string
	ESPassword  string
	// ESIndexPrefix 转换后的 ES 索引前缀，例如 "ecommerce_"
	ESIndexPrefix string

	// 全量重新索引配置
	ReindexMode   bool
	ReindexTopics string
	// ReindexThenLive: 全量同步完成后是否继续运行实时同步（适用于 K8s Deployment）
	ReindexThenLive bool
	// LiveTopics: 实时同步的 Kafka Topic 列表，逗号分隔（不带前缀）
	LiveTopics string

	// 数据库连接配置
	DBHost        string
	DBPort        string
	DBUser        string
	DBPassword    string
	DBName        string
	DBSSLMode     string
	DBSSLCert     string
	DBSSLKey      string
	DBSSLRootCert string

	DependencyRetryInitialDelay time.Duration
	DependencyRetryMaxDelay     time.Duration
	DependencyProbeTimeout      time.Duration
}

func Load() (*Config, error) {
	initialDelay, err := getEnvDuration("DEPENDENCY_RETRY_INITIAL_DELAY", time.Second)
	if err != nil {
		return nil, err
	}
	maxDelay, err := getEnvDuration("DEPENDENCY_RETRY_MAX_DELAY", 30*time.Second)
	if err != nil {
		return nil, err
	}
	probeTimeout, err := getEnvDuration("DEPENDENCY_PROBE_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, err
	}

	return &Config{
		KafkaBrokers:     getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaGroupID:     getEnv("KAFKA_GROUP_ID", "es-sync-consumer"),
		KafkaTopicPrefix: getEnv("KAFKA_TOPIC_PREFIX", "ecommerce_cdc."),

		ESAddresses:   getEnvSlice("ES_ADDRESSES", []string{"http://localhost:9200"}),
		ESUsername:    getEnv("ES_USERNAME", "elastic"),
		ESPassword:    getEnv("ES_PASSWORD", ""),
		ESIndexPrefix: getEnv("ES_INDEX_PREFIX", "ecommerce_"),

		ReindexMode:     getEnvBool("REINDEX_MODE", false),
		ReindexTopics:   getEnv("REINDEX_TOPICS", "ecommerce_cdc.orders.order_main,ecommerce_cdc.orders.order_item,ecommerce_cdc.orders.order_log,ecommerce_cdc.products.skus,ecommerce_cdc.products.spus,ecommerce_cdc.products.sale_detail"),
		ReindexThenLive: getEnvBool("REINDEX_THEN_LIVE", false),
		LiveTopics:      getEnv("LIVE_TOPICS", "ecommerce_cdc.orders.order_main,ecommerce_cdc.orders.order_item,ecommerce_cdc.orders.order_log,ecommerce_cdc.products.skus,ecommerce_cdc.products.spus,ecommerce_cdc.products.sale_detail"),

		DBHost:        getEnv("DB_HOST", "localhost"),
		DBPort:        getEnv("DB_PORT", "5432"),
		DBUser:        getEnv("DB_USER", "postgres"),
		DBPassword:    getEnv("DB_PASSWORD", ""),
		DBName:        getEnv("DB_NAME", "postgres"),
		DBSSLMode:     getEnv("DB_SSL_MODE", "disable"),
		DBSSLCert:     getEnv("DB_SSL_CERT", ""),
		DBSSLKey:      getEnv("DB_SSL_KEY", ""),
		DBSSLRootCert: getEnv("DB_SSL_ROOT_CERT", ""),

		DependencyRetryInitialDelay: initialDelay,
		DependencyRetryMaxDelay:     maxDelay,
		DependencyProbeTimeout:      probeTimeout,
	}, nil
}

func getEnvBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		return v == "true" || v == "1"
	}
	return fallback
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvSlice(key string, fallback []string) []string {
	if v := os.Getenv(key); v != "" {
		var values []string
		for _, value := range strings.Split(v, ",") {
			if value = strings.TrimSpace(value); value != "" {
				values = append(values, value)
			}
		}
		return values
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be positive", key)
	}
	return duration, nil
}
