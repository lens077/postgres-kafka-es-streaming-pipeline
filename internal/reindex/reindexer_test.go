package reindex

import (
	"reflect"
	"testing"
	"time"
)

func TestQuoteIdentifier(t *testing.T) {
	cases := map[string]string{
		"orders":     `"orders"`,
		`odd"schema`: `"odd""schema"`,
	}
	for input, want := range cases {
		if got := quoteIdentifier(input); got != want {
			t.Fatalf("quoteIdentifier(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestNormalizePostgresValueMatchesDebeziumConnectModes(t *testing.T) {
	cases := []struct {
		name         string
		databaseType string
		input        any
		want         any
	}{
		{name: "date uses Connect epoch days", databaseType: "DATE", input: time.Date(2026, 2, 24, 12, 30, 0, 0, time.FixedZone("CST", 8*60*60)), want: int64(20508)},
		{name: "numeric uses configured double mode", databaseType: "NUMERIC", input: []byte("10999.25"), want: 10999.25},
		{name: "jsonb remains a JSON string", databaseType: "JSONB", input: []byte(`{"颜色":"蓝色"}`), want: `{"颜色":"蓝色"}`},
		{name: "null remains null", databaseType: "TEXT", input: nil, want: nil},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got, err := normalizePostgresValue(test.databaseType, test.input)
			if err != nil {
				t.Fatalf("normalizePostgresValue() error = %v", err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("normalizePostgresValue() = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestNormalizePostgresValueRejectsUnexpectedDateType(t *testing.T) {
	if _, err := normalizePostgresValue("DATE", "2026-02-24"); err == nil {
		t.Fatal("normalizePostgresValue() error = nil, want type error")
	}
}
