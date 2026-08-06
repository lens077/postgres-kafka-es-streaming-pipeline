package kafka

import "testing"

func TestIsTombstone(t *testing.T) {
	tombstones := map[string][]byte{
		"零长度(ByteArrayConverter 等)": {},
		"nil":                       nil,
		// 回归用例：JsonConverter 会把 null value 序列化成字面量 "null"。
		// 只判断 len==0 会漏掉这种，消息被当普通记录解析成 nil map，
		// 最终落到「No ID found」分支静默跳过 —— 与不处理删除等价。
		"JsonConverter 的字面量 null": []byte("null"),
		"带空白的 null":              []byte("  null\n"),
	}
	for name, v := range tombstones {
		t.Run(name, func(t *testing.T) {
			if !isTombstone(v) {
				t.Fatalf("expected %s to be treated as tombstone", name)
			}
		})
	}

	normal := map[string][]byte{
		"普通记录":              []byte(`{"id":1,"name":"x"}`),
		"字段值里含 null 不算":     []byte(`{"id":1,"deleted_at":null}`),
		"字符串 \"null\" 不算":   []byte(`"null"`),
	}
	for name, v := range normal {
		t.Run(name, func(t *testing.T) {
			if isTombstone(v) {
				t.Fatalf("expected %s NOT to be treated as tombstone", name)
			}
		})
	}
}

func TestExtractKeyIDSchemaWrapped(t *testing.T) {
	// key.converter.schemas.enable=true（Kafka Connect 默认）时的实际形态，
	// 取自集群里 ecommerce_cdc.products.spus 的一条真实 tombstone。
	key := []byte(`{"schema":{"type":"struct","fields":[{"type":"int64","optional":false,"default":0,"field":"id"}],"optional":false,"name":"ecommerce_cdc.products.spus.Key"},"payload":{"id":6}}`)

	id, ok := extractKeyID(key)
	if !ok {
		t.Fatal("expected key to be parsed")
	}
	if id != "6" {
		t.Fatalf("expected id 6, got %q", id)
	}
}

func TestExtractKeyIDFlat(t *testing.T) {
	// key.converter.schemas.enable=false 时没有 schema 包装
	id, ok := extractKeyID([]byte(`{"id":42}`))
	if !ok {
		t.Fatal("expected key to be parsed")
	}
	if id != "42" {
		t.Fatalf("expected id 42, got %q", id)
	}
}

func TestExtractKeyIDLargeBigint(t *testing.T) {
	// 回归用例：主键是 bigint。若用默认的 float64 解码，
	// fmt.Sprint 会输出 "1.234567890123456e+15"，拿去当 ES 的 _id 就删错文档了。
	id, ok := extractKeyID([]byte(`{"payload":{"id":1234567890123456}}`))
	if !ok {
		t.Fatal("expected key to be parsed")
	}
	if id != "1234567890123456" {
		t.Fatalf("expected exact bigint, got %q", id)
	}
}

func TestExtractKeyIDNonIDPrimaryKey(t *testing.T) {
	// 主键字段不叫 id，但只有一个字段时应该能取出来
	id, ok := extractKeyID([]byte(`{"payload":{"order_no":"A-1001"}}`))
	if !ok {
		t.Fatal("expected single-field key to be parsed")
	}
	if id != "A-1001" {
		t.Fatalf("expected A-1001, got %q", id)
	}
}

func TestExtractKeyIDUnusable(t *testing.T) {
	cases := map[string][]byte{
		"空 key":     nil,
		"非 JSON":    []byte("not-json"),
		"复合主键无法映射为单个 _id": []byte(`{"payload":{"tenant_id":1,"order_no":"A-1001"}}`),
	}

	for name, key := range cases {
		t.Run(name, func(t *testing.T) {
			if _, ok := extractKeyID(key); ok {
				t.Fatalf("expected %s to be rejected", name)
			}
		})
	}
}
