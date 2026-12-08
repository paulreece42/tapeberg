package main

import "testing"

func TestFlushLimitsDefaults(t *testing.T) {
	files, bytes := (Config{}).flushLimits()
	if files != defaultTapeFlushFiles || bytes != defaultTapeFlushBytes {
		t.Fatalf("defaults = %d files/%d bytes, want %d/%d", files, bytes, defaultTapeFlushFiles, defaultTapeFlushBytes)
	}
}

func TestLoadConfigTapeFlushLimits(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_TAPE_FLUSH_FILES", "7")
	t.Setenv("TAPEBERG_TAPE_FLUSH_BYTES", "123456789")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.TapeFlushFiles != 7 || cfg.TapeFlushBytes != 123456789 {
		t.Fatalf("flush limits = %d/%d, want 7/123456789", cfg.TapeFlushFiles, cfg.TapeFlushBytes)
	}
}

func TestLoadConfigTapeFlushRejectsNonPositive(t *testing.T) {
	for _, key := range []string{"TAPEBERG_TAPE_FLUSH_FILES", "TAPEBERG_TAPE_FLUSH_BYTES"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
			t.Setenv("TAPEBERG_DRIVE", "/dev/null")
			t.Setenv("TAPEBERG_CHANGER", "manual")
			t.Setenv("TAPEBERG_BUFFER", t.TempDir())
			t.Setenv(key, "0")
			if _, err := LoadConfig(); err == nil {
				t.Fatalf("%s=0 should fail", key)
			}
		})
	}
}