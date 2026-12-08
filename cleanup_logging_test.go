package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type failingDeleteCache struct {
	Cache
	err error
}

func (f failingDeleteCache) Delete(context.Context, string) error { return f.err }

type failingUnloadChanger struct {
	Changer
	err error
}

func (f failingUnloadChanger) Unload() error { return f.err }

func TestDeleteCacheLoggedFailure(t *testing.T) {
	out := captureLogOutput(slog.LevelInfo, func() {
		err := deleteCacheLogged(context.Background(), failingDeleteCache{err: errors.New("denied")}, "/cache/x", "test cleanup")
		if err == nil {
			t.Fatal("deleteCacheLogged should return the backend error")
		}
	})
	if !strings.Contains(out, "cache: delete /cache/x FAILED (test cleanup): denied") {
		t.Fatalf("cache delete failure was silent:\n%s", out)
	}
}

func TestDeleteCacheLoggedSuccessIsDebug(t *testing.T) {
	out := captureLogOutput(slog.LevelDebug, func() {
		if err := deleteCacheLogged(context.Background(), failingDeleteCache{}, "/cache/x", "test cleanup"); err != nil {
			t.Fatal(err)
		}
	})
	if !strings.Contains(out, "cache: deleted /cache/x (test cleanup)") {
		t.Fatalf("debug success log missing:\n%s", out)
	}
	out = captureLogOutput(slog.LevelInfo, func() {
		if err := deleteCacheLogged(context.Background(), failingDeleteCache{}, "/cache/x", "test cleanup"); err != nil {
			t.Fatal(err)
		}
	})
	if strings.Contains(out, "cache: deleted") {
		t.Fatalf("routine cache deletion must not spam INFO:\n%s", out)
	}
}

func TestRemoveScratchLoggedFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nonempty")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "child"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := captureLogOutput(slog.LevelInfo, func() { removeScratchLogged(path, "test cleanup") })
	if !strings.Contains(out, "cleanup: remove "+path+" FAILED (test cleanup)") {
		t.Fatalf("scratch removal failure was silent:\n%s", out)
	}
}

func TestNotifyLoggedFailure(t *testing.T) {
	old := notifyDeliver
	notifyDeliver = func(*Notifier, string) error { return errors.New("webhook 500") }
	defer func() { notifyDeliver = old }()

	out := captureLogOutput(slog.LevelInfo, func() {
		notifyLogged(&Notifier{WebhookURL: "http://example.invalid"}, "test message")
	})
	if !strings.Contains(out, "notify FAILED: webhook 500") {
		t.Fatalf("notification failure was silent:\n%s", out)
	}
}

type failingCloser struct{}

func (failingCloser) Close() error { return errors.New("close boom") }

func TestCloseLoggedFailure(t *testing.T) {
	out := captureLogOutput(slog.LevelInfo, func() { closeLogged(failingCloser{}, "test file") })
	if !strings.Contains(out, "test file close FAILED: close boom") {
		t.Fatalf("close failure was silent:\n%s", out)
	}
}

func TestUnloadLoggedFailure(t *testing.T) {
	out := captureLogOutput(slog.LevelInfo, func() {
		unloadLogged(failingUnloadChanger{err: errors.New("changer stuck")}, "test cleanup")
	})
	if !strings.Contains(out, "worker: unload FAILED (test cleanup): changer stuck") {
		t.Fatalf("unload failure was silent:\n%s", out)
	}
}
