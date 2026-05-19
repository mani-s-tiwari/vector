package config

import "testing"

func TestParseCSVTrimsAndDropsEmptyValues(t *testing.T) {
	got := parseCSV("nats://a:4222, nats://b:4222,")
	want := []string{"nats://a:4222", "nats://b:4222"}

	if len(got) != len(want) {
		t.Fatalf("len(parseCSV()) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("parseCSV()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestIsOriginAllowed(t *testing.T) {
	cfg := &Config{AllowedOrigins: []string{"https://app.example.com"}}

	if !cfg.IsOriginAllowed("") {
		t.Fatal("empty origin should be allowed for non-browser clients")
	}
	if !cfg.IsOriginAllowed("https://app.example.com") {
		t.Fatal("configured origin should be allowed")
	}
	if cfg.IsOriginAllowed("https://evil.example.com") {
		t.Fatal("unconfigured origin should be rejected")
	}
}
