package pkg

import "testing"

func TestTopicToVersionedIndexMatchesSinkAlias(t *testing.T) {
	got := TopicToVersionedIndex(
		"ecommerce_cdc.orders.order_main",
		"ecommerce_cdc.",
		"ecommerce_",
		"_v20260828",
	)
	if want := "ecommerce_orders_order_main_v20260828"; got != want {
		t.Fatalf("versioned index = %q, want %q", got, want)
	}
}
