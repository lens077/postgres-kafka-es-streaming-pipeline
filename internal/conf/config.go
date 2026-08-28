package conf

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	// KafkaTopicPrefix 仅用于将表名映射到与实时 Sink 相同的索引名。
	KafkaTopicPrefix string

	ESAddresses []string
	ESUsername  string
	ESPassword  string
	// ESIndexPrefix 和 ESIndexSuffix 共同生成全量重建目标索引。
	ESIndexPrefix string
	ESIndexSuffix string

	// ReindexTopics 是独立 Job 要扫描的 schema.table 列表。
	ReindexTopics string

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
		KafkaTopicPrefix: getEnv("KAFKA_TOPIC_PREFIX", "ecommerce_cdc."),

		ESAddresses:   getEnvSlice("ES_ADDRESSES", []string{"http://localhost:9200"}),
		ESUsername:    getEnv("ES_USERNAME", "elastic"),
		ESPassword:    getEnv("ES_PASSWORD", ""),
		ESIndexPrefix: getEnv("ES_INDEX_PREFIX", "ecommerce_"),
		ESIndexSuffix: getEnv("ES_INDEX_SUFFIX", ""),

		ReindexTopics: getEnv("REINDEX_TOPICS", ""),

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

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvSlice(key string, fallback []string) []string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	var values []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			values = append(values, item)
		}
	}
	return values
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
