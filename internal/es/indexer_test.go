package es

import "testing"

func TestShardForDocumentIDIsStableAndBounded(t *testing.T) {
	const shardCount = 4
	documentIDs := []string{"1", "42", "order-1001", "1234567890123456"}

	for _, documentID := range documentIDs {
		first := shardForDocumentID(documentID, shardCount)
		if first < 0 || first >= shardCount {
			t.Fatalf("document ID %q routed outside shard range: %d", documentID, first)
		}

		for range 10 {
			if shard := shardForDocumentID(documentID, shardCount); shard != first {
				t.Fatalf("document ID %q routed inconsistently: first=%d, next=%d", documentID, first, shard)
			}
		}
	}
}

func TestShardForDocumentIDUsesDocumentID(t *testing.T) {
	// These FNV-1a values pin the routing algorithm; changing it would reshuffle
	// in-flight documents between workers and could reintroduce write/delete races.
	cases := map[string]int{
		"1":                0,
		"42":               3,
		"order-1001":       0,
		"1234567890123456": 3,
	}

	for documentID, want := range cases {
		if got := shardForDocumentID(documentID, bulkIndexerShardCount); got != want {
			t.Errorf("shardForDocumentID(%q) = %d, want %d", documentID, got, want)
		}
	}
}
