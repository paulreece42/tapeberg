package main

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
)

func captureLogOutput(level slog.Level, fn func()) string {
	old := logLogger
	var buf bytes.Buffer
	logLogger = newLoggerTo(&buf, level)
	defer func() { logLogger = old }()
	fn()
	return buf.String()
}

func TestArchiveBatchFlushLogsProgress(t *testing.T) {
	b := &archiveBatch{
		pending: []pendingArchive{
			{req: ArchiveReq{ID: 1, Size: 10}},
			{req: ArchiveReq{ID: 2, Size: 20}},
		},
		bytes:      30,
		flushFn:    func() error { return nil },
		finalizeFn: func(pendingArchive) error { return nil },
	}
	out := captureLogOutput(slog.LevelInfo, func() {
		if err := b.flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
	})
	for _, want := range []string{"flushing 2 file(s) (30 bytes)", "flush complete"} {
		if !strings.Contains(out, want) {
			t.Fatalf("flush log missing %q:\n%s", want, out)
		}
	}
}

func TestArchiveBatchFlushLogsFailure(t *testing.T) {
	b := &archiveBatch{
		pending: []pendingArchive{{req: ArchiveReq{ID: 1, Size: 10}}},
		bytes:   10,
		flushFn: func() error { return errors.New("EIO") },
	}
	out := captureLogOutput(slog.LevelInfo, func() {
		if err := b.flush(); err == nil {
			t.Fatal("flush should fail")
		}
	})
	if !strings.Contains(out, "flush FAILED") || !strings.Contains(out, "EIO") {
		t.Fatalf("flush failure was silent:\n%s", out)
	}
}

func TestArchiveBatchAbortLogsRequeueFailure(t *testing.T) {
	b := &archiveBatch{
		pending: []pendingArchive{{req: ArchiveReq{ID: 7}}},
		abortFn: func(pendingArchive) error { return errors.New("db down") },
	}
	out := captureLogOutput(slog.LevelInfo, func() { b.abort() })
	if !strings.Contains(out, "requeue FAILED") || !strings.Contains(out, "db down") {
		t.Fatalf("requeue failure was silent:\n%s", out)
	}
}

func TestTapeWriteSessionFlushLogsFailure(t *testing.T) {
	old := writeTapeFlush
	writeTapeFlush = func(*os.File) error { return errors.New("EIO") }
	defer func() { writeTapeFlush = old }()

	f, err := os.OpenFile(t.TempDir()+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "T1", fd: f, dirty: true, files: 1}
	out := captureLogOutput(slog.LevelInfo, func() {
		if err := s.flush(); err == nil {
			t.Fatal("flush should fail")
		}
	})
	if !strings.Contains(out, "tape flush FAILED") || !strings.Contains(out, "EIO") {
		t.Fatalf("tape flush failure was silent:\n%s", out)
	}
}
