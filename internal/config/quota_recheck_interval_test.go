package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestQuotaRecheckIntervalSecondsConfig(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		want      int
	}{
		{"default when absent", "port: 8317\n", 900},
		{"v8 routing.cooldown key", "routing:\n  cooldown:\n    quota-recheck-interval-seconds: 120\n", 120},
		{"v8 explicit zero turns it off", "routing:\n  cooldown:\n    quota-recheck-interval-seconds: 0\n", 0},
		{"legacy top-level key", "quota-recheck-interval-seconds: 300\n", 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, errParse := ParseConfigBytes([]byte(tc.raw))
			if errParse != nil {
				t.Fatalf("ParseConfigBytes() error = %v", errParse)
			}
			if parsed.QuotaRecheckIntervalSeconds != tc.want {
				t.Fatalf("ParseConfigBytes() QuotaRecheckIntervalSeconds = %d, want %d", parsed.QuotaRecheckIntervalSeconds, tc.want)
			}

			path := filepath.Join(t.TempDir(), "config.yaml")
			if errWrite := os.WriteFile(path, []byte(tc.raw), 0o600); errWrite != nil {
				t.Fatal(errWrite)
			}
			loaded, errLoad := LoadConfig(path)
			if errLoad != nil {
				t.Fatalf("LoadConfig() error = %v", errLoad)
			}
			if loaded.QuotaRecheckIntervalSeconds != tc.want {
				t.Fatalf("LoadConfig() QuotaRecheckIntervalSeconds = %d, want %d", loaded.QuotaRecheckIntervalSeconds, tc.want)
			}
		})
	}
}
