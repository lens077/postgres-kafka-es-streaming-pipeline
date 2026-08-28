package reindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"postgres-kafka-es-streaming-pipeline/internal/conf"
	"postgres-kafka-es-streaming-pipeline/internal/es"
	"postgres-kafka-es-streaming-pipeline/pkg"

	_ "github.com/lib/pq"
)

type Reindexer struct {
	db      *sql.DB
	indexer *es.Indexer
	config  *conf.Config
}

func NewReindexer(cfg *conf.Config, esClient *elasticsearch.TypedClient) (*Reindexer, error) {
	db, err := openDatabase(cfg)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	indexer, err := es.NewIndexer(esClient)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create indexer: %w", err)
	}

	return &Reindexer{db: db, indexer: indexer, config: cfg}, nil
}

func Check(ctx context.Context, cfg *conf.Config) error {
	db, err := openDatabase(cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	return nil
}

func openDatabase(cfg *conf.Config) (*sql.DB, error) {
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		cfg.DBHost, cfg.DBPort, cfg.DBUser, cfg.DBPassword, cfg.DBName, cfg.DBSSLMode,
	)

	// 根据 SSL 模式添加证书参数
	if cfg.DBSSLMode != "disable" && cfg.DBSSLMode != "" {
		if cfg.DBSSLCert != "" {
			connStr += fmt.Sprintf(" sslcert=%s", cfg.DBSSLCert)
		}
		if cfg.DBSSLKey != "" {
			connStr += fmt.Sprintf(" sslkey=%s", cfg.DBSSLKey)
		}
		if cfg.DBSSLRootCert != "" {
			connStr += fmt.Sprintf(" sslrootcert=%s", cfg.DBSSLRootCert)
		}
	}

	connStr += " connect_timeout=5"
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}
	return db, nil
}

func (r *Reindexer) Close() error {
	var errs []error
	if r.db != nil {
		errs = append(errs, r.db.Close())
	}
	if r.indexer != nil {
		errs = append(errs, r.indexer.Close())
	}
	return errors.Join(errs...)
}

func (r *Reindexer) FullReindex(ctx context.Context) error {
	topicsStr := r.config.ReindexTopics
	if len(topicsStr) == 0 {
		log.Println("No topics specified for reindexing, skipping")
		return nil
	}
	topics := strings.Split(topicsStr, ",")
	log.Printf("Starting full reindex for topics: %v", topics)

	for _, topic := range topics {
		if err := r.reindexTable(ctx, topic); err != nil {
			log.Printf("Failed to reindex topic %s: %v", topic, err)
			return err
		}
	}

	log.Println("Full reindex completed successfully")
	return nil
}

func quoteIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}

func normalizePostgresValue(databaseType string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}

	switch strings.ToUpper(databaseType) {
	case "DATE":
		date, ok := value.(time.Time)
		if !ok {
			return nil, fmt.Errorf("DATE value has type %T, want time.Time", value)
		}
		year, month, day := date.Date()
		return time.Date(year, month, day, 0, 0, 0, 0, time.UTC).Unix() / 86400, nil
	case "NUMERIC", "DECIMAL":
		var text string
		switch numeric := value.(type) {
		case []byte:
			text = string(numeric)
		case string:
			text = numeric
		default:
			return nil, fmt.Errorf("%s value has type %T, want text", databaseType, value)
		}
		parsed, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, fmt.Errorf("parse %s value %q: %w", databaseType, text, err)
		}
		return parsed, nil
	}

	if bytes, ok := value.([]byte); ok {
		return string(bytes), nil
	}
	return value, nil
}

func (r *Reindexer) reindexTable(ctx context.Context, topic string) error {
	parts := strings.Split(topic, ".")
	if len(parts) != 2 {
		return fmt.Errorf("invalid topic format: %s, expected schema.table", topic)
	}
	schema := parts[0]
	table := parts[1]

	indexName := pkg.TopicToVersionedIndex(
		r.config.KafkaTopicPrefix+topic,
		r.config.KafkaTopicPrefix,
		r.config.ESIndexPrefix,
		r.config.ESIndexSuffix,
	)

	log.Printf("Reindexing table %s.%s to index %s", schema, table, indexName)

	query := fmt.Sprintf("SELECT * FROM %s.%s", quoteIdentifier(schema), quoteIdentifier(table))
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("failed to query table %s.%s: %w", schema, table, err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return fmt.Errorf("failed to get columns: %w", err)
	}
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("failed to get column types: %w", err)
	}

	count := 0
	for rows.Next() {
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return fmt.Errorf("scan row from %s.%s: %w", schema, table, err)
		}

		doc := make(map[string]interface{}, len(columns))
		for i, col := range columns {
			value, err := normalizePostgresValue(columnTypes[i].DatabaseTypeName(), values[i])
			if err != nil {
				return fmt.Errorf("normalize %s.%s column %s: %w", schema, table, col, err)
			}
			doc[col] = value
		}

		if err := r.indexer.IndexDocument(ctx, indexName, doc); err != nil {
			return fmt.Errorf("queue document for %s.%s: %w", schema, table, err)
		}

		count++
		if count%1000 == 0 {
			log.Printf("Indexed %d documents for %s.%s", count, schema, table)
		}
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("error iterating rows: %w", err)
	}

	log.Printf("Finished reindexing %d documents for %s.%s", count, schema, table)
	return nil
}
