package reindex

import "testing"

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
