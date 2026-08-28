package es

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esutil"
)

const bulkIndexerShardCount = 4

type Indexer struct {
	es           *elasticsearch.TypedClient
	bulkIndexers []esutil.BulkIndexer
	checkedIndex sync.Map // 缓存已确认存在的索引名
	failureMu    sync.Mutex
	failures     []error
}

func NewIndexer(es *elasticsearch.TypedClient) (*Indexer, error) {
	indexer := &Indexer{
		es:           es,
		bulkIndexers: make([]esutil.BulkIndexer, 0, bulkIndexerShardCount),
	}

	// A document is always routed to the same single-worker indexer. This keeps
	// operations for that document ordered while the shards still flush in parallel.
	for shard := 0; shard < bulkIndexerShardCount; shard++ {
		bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
			Client:        &es.BaseClient,
			NumWorkers:    1,
			FlushBytes:    5e+6,
			FlushInterval: 1 * time.Second,
		})
		if err != nil {
			_ = indexer.Close()
			return nil, fmt.Errorf("create bulk indexer shard %d: %w", shard, err)
		}
		indexer.bulkIndexers = append(indexer.bulkIndexers, bi)
	}

	return indexer, nil
}

func shardForDocumentID(docID string, shardCount int) int {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(docID))
	return int(hash.Sum32() % uint32(shardCount))
}

func (i *Indexer) bulkIndexerFor(docID string) esutil.BulkIndexer {
	return i.bulkIndexers[shardForDocumentID(docID, len(i.bulkIndexers))]
}

func (i *Indexer) EnsureIndex(ctx context.Context, indexName string) error {
	if _, ok := i.checkedIndex.Load(indexName); ok {
		return nil
	}

	exists, err := i.es.Indices.Exists(indexName).Do(ctx)
	if err != nil {
		return fmt.Errorf("check index %s: %w", indexName, err)
	}
	if !exists {
		return fmt.Errorf("index %s does not exist; run the index bootstrap first", indexName)
	}
	i.checkedIndex.Store(indexName, true)
	return nil
}

func (i *Indexer) recordFailure(err error) {
	i.failureMu.Lock()
	defer i.failureMu.Unlock()
	i.failures = append(i.failures, err)
}

func (i *Indexer) IndexDocument(ctx context.Context, index string, doc map[string]interface{}) error {
	if err := i.EnsureIndex(ctx, index); err != nil {
		return err
	}

	id, ok := doc["id"]
	if !ok {
		return fmt.Errorf("document missing primary key 'id'")
	}

	body, _ := json.Marshal(doc)
	documentID := fmt.Sprint(id)
	return i.bulkIndexerFor(documentID).Add(ctx, esutil.BulkIndexerItem{
		Action:     "index", // 幂等操作：存在则覆盖，不存在则创建
		Index:      index,
		DocumentID: documentID,
		Body:       bytes.NewReader(body),
		OnFailure: func(ctx context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
			if err == nil {
				err = fmt.Errorf("%s: %s", res.Error.Type, res.Error.Reason)
			}
			failure := fmt.Errorf("index %s document %s: %w", index, documentID, err)
			i.recordFailure(failure)
			log.Printf("Bulk error: %v", failure)
		},
	})
}

// DeleteDocument 删除一个文档。
//
// 走 BulkIndexer 而不是直接 i.es.Delete()，有两个原因：
//
//  1. 顺序。IndexDocument 是异步入队、按 FlushInterval 批量刷新的，而直接 Delete
//     是立即执行的。对同一个文档「先写后删」时，删除会赶在批量写入落库之前执行，
//     然后那条写入把已删的文档又建回来 —— 删除表面成功、实际被复活。
//     两者进同一条队列后，至少不再是必然乱序。
//  2. 404。文档本就不存在时直接 Delete 会返回错误，冒泡到 consumer 的
//     "Critical process error" 分支。但对删除来说「目标不存在」就是期望的终态
//     （重复消费、或该文档从未同步成功），不该当错误处理。这里在 OnFailure 里
//     按状态码放行。
//
// IndexDocument 和 DeleteDocument 都按 FNV-1a(docID) % 4 路由到相同的单 worker
// BulkIndexer。因此同一文档的操作会在同一条队列内按加入顺序发送，不同文档仍可并行。
func (i *Indexer) DeleteDocument(ctx context.Context, index string, docID string) error {
	if err := i.EnsureIndex(ctx, index); err != nil {
		return err
	}

	return i.bulkIndexerFor(docID).Add(ctx, esutil.BulkIndexerItem{
		Action:     "delete",
		Index:      index,
		DocumentID: docID,
		OnFailure: func(ctx context.Context, item esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
			if res.Status == 404 || res.Result == "not_found" {
				return
			}
			if err == nil {
				err = fmt.Errorf("%s: %s", res.Error.Type, res.Error.Reason)
			}
			failure := fmt.Errorf("delete %s document %s: %w", index, docID, err)
			i.recordFailure(failure)
			log.Printf("Bulk delete error: %v", failure)
		},
	})
}

func (i *Indexer) Close() error {
	ctx := context.Background()
	var errs []error
	for shard, bi := range i.bulkIndexers {
		if err := bi.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close bulk indexer shard %d: %w", shard, err))
		}
	}
	i.failureMu.Lock()
	errs = append(errs, i.failures...)
	i.failureMu.Unlock()
	return errors.Join(errs...)
}
