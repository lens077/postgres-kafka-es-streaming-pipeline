package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"

	"postgres-kafka-es-streaming-pipeline/internal/conf"
	"postgres-kafka-es-streaming-pipeline/internal/es"
	"postgres-kafka-es-streaming-pipeline/pkg"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader  *kafka.Reader
	indexer *es.Indexer
	config  *conf.Config
}

func NewConsumer(cfg *conf.Config, topics []string, indexer *es.Indexer) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		GroupID:        cfg.KafkaGroupID,
		GroupTopics:    topics,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: 0,    // 严格手动提交，保证至少消费一次
	})
	return &Consumer{reader: reader, indexer: indexer, config: cfg}
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			if errors.Is(err, io.EOF) {
				return fmt.Errorf("Kafka reader closed: %w", err)
			}
			return fmt.Errorf("fetch Kafka message: %w", err)
		}

		// 处理消息并根据结果决定是否提交 Offset
		if err := c.processMessage(ctx, msg); err != nil {
			log.Printf("Critical process error (Offset %d): %v", msg.Offset, err)
			// 策略：如果不是数据格式问题，可以考虑暂不提交，程序重启后重试
			continue
		}

		// 成功存入 BulkIndexer 队列后提交 Offset
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("Offset commit failed: %v", err)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

// extractKeyID 从 Debezium 的消息 key 里取出主键。
//
// key 有两种形态，取决于 key.converter.schemas.enable：
//
//	true（Kafka Connect 默认）：{"schema":{...},"payload":{"id":6}}
//	false：                    {"id":6}
//
// 用 UseNumber 而不是默认的 float64 解码：主键是 bigint，用 float64 承接后
// fmt.Sprint 会对大数输出科学计数法（如 1234567890123 → "1.234567890123e+12"），
// 拿去当 ES 的 _id 就对不上了。
func extractKeyID(key []byte) (string, bool) {
	if len(key) == 0 {
		return "", false
	}

	dec := json.NewDecoder(bytes.NewReader(key))
	dec.UseNumber()

	var raw map[string]interface{}
	if err := dec.Decode(&raw); err != nil {
		return "", false
	}

	fields := raw
	if payload, ok := raw["payload"].(map[string]interface{}); ok {
		fields = payload
	}

	if id, ok := fields["id"]; ok {
		return fmt.Sprint(id), true
	}
	// 主键字段不叫 id、且只有一个字段时，直接用它。
	// 复合主键无法映射成单个 ES _id，交由调用方按 false 处理。
	if len(fields) == 1 {
		for _, v := range fields {
			return fmt.Sprint(v), true
		}
	}
	return "", false
}

// isTombstone 判断一条消息是否为 tombstone（删除标记）。
//
// 有两种字节形态，取决于 value.converter：
//
//	零长度         —— 原始的 null value（如 ByteArrayConverter）
//	字面量 "null"  —— JsonConverter 会把 null 序列化成 4 个字节的 JSON null
//
// 后者是实测踩到的：只判断 len(Value)==0 会漏掉 JsonConverter 的形态，
// 消息随后被当成普通记录解析，得到一个 nil map，最终落到「No ID found」分支
// 并静默跳过 —— 现象和完全不处理 tombstone 一模一样。
func isTombstone(value []byte) bool {
	if len(value) == 0 {
		return true
	}
	return bytes.Equal(bytes.TrimSpace(value), []byte("null"))
}

func (c *Consumer) processMessage(ctx context.Context, msg kafka.Message) error {
	indexName := pkg.TopicToIndex(msg.Topic, c.config.KafkaTopicPrefix, c.config.ESIndexPrefix)

	// ── tombstone：空 value 的消息代表「删除」，不是「无内容」 ─────────────────
	//
	// 这里此前是 `if len(msg.Value) == 0 { return nil }`，把 tombstone 当噪声跳过，
	// 位移照常提交 —— 结果是删除永远同步不到 ES，且 LAG 归零、日志干净，
	// 从任何监控指标上都看不出问题。
	//
	// 正常情况下连接器配了 delete.tombstone.handling.mode=rewrite，删除会以带
	// __deleted 字段的普通消息到达（见下方分支），走不到这里。但该配置一旦被改回
	// 默认值（或换个连接器），tombstone 就会重新出现 —— 所以这里必须能兜住，
	// 不能依赖上游配置正确。
	if isTombstone(msg.Value) {
		id, ok := extractKeyID(msg.Key)
		if !ok {
			log.Printf("Warning: tombstone at offset %d has no usable key, skipping. raw key: %q",
				msg.Offset, string(msg.Key))
			return nil
		}
		log.Printf("Tombstone at offset %d: deleting %s/_doc/%s", msg.Offset, indexName, id)
		return c.indexer.DeleteDocument(ctx, indexName, id)
	}

	// 1. 将整条消息解析为 map
	//
	// 同样用 UseNumber：bigint 主键经 float64 中转会丢精度，
	// 直接影响 IndexDocument 里用作 ES _id 的那个值。
	var record map[string]interface{}
	dec := json.NewDecoder(bytes.NewReader(msg.Value))
	dec.UseNumber()
	if err := dec.Decode(&record); err != nil {
		return nil
	}
	// 因为启用了 unwrap，record 就是数据本身
	// 如果是删除，unwrap 会加上 __deleted 字段
	if deleted, ok := record["__deleted"].(string); ok && deleted == "true" {
		return c.indexer.DeleteDocument(ctx, indexName, fmt.Sprint(record["id"]))
	}

	// var record map[string]interface{}
	// if err := json.Unmarshal(msg.Value, &record); err != nil {
	// 	log.Printf("Unmarshal failed at Offset %d: %v", msg.Offset, err)
	// 	return nil // 坏数据跳过，不阻塞 Offset
	// }

	// 2. 鲁棒性检查：判断是“展平格式”还是“标准 Debezium 格式”
	// 检查是否存在 payload 字段，如果存在则提取 after
	// if payload, ok := record["payload"].(map[string]interface{}); ok {
	// 	if after, ok := payload["after"].(map[string]interface{}); ok {
	// 		record = after
	// 	} else if op, ok := payload["op"].(string); ok && op == "d" {
	// 		// 处理删除逻辑
	// 		if before, ok := payload["before"].(map[string]interface{}); ok {
	// 			id := before["id"]
	// 			return c.indexer.DeleteDocument(ctx, indexName, fmt.Sprint(id))
	// 		}
	// 	}
	// }

	// 3. 检查是否有 ID 字段（此时 record 已经是展平后的数据了）
	if _, ok := record["id"]; !ok {
		log.Printf("Warning: No ID found in message at Offset %d, raw: %s", msg.Offset, string(msg.Value))
		return nil
	}

	// 4. 写入 ES
	return c.indexer.IndexDocument(ctx, indexName, record)
}
