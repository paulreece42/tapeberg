package main

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestS3ErrorLogging(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/bucket/missing-key", nil)

	out := captureLogOutput(slog.LevelDebug, func() {
		logS3Error(req, errS3("NoSuchKey", "key does not exist", http.StatusNotFound))
	})
	if !strings.Contains(out, "s3: GET /bucket/missing-key: NoSuchKey: key does not exist") {
		t.Fatalf("S3 4xx debug log missing:\n%s", out)
	}

	out = captureLogOutput(slog.LevelInfo, func() {
		logS3Error(req, errS3("NoSuchKey", "key does not exist", http.StatusNotFound))
	})
	if strings.Contains(out, "NoSuchKey") {
		t.Fatalf("expected client errors must not spam INFO:\n%s", out)
	}

	out = captureLogOutput(slog.LevelInfo, func() {
		logS3Error(req, errors.New("catalog unavailable"))
	})
	if !strings.Contains(out, "s3: GET /bucket/missing-key: catalog unavailable") {
		t.Fatalf("S3 internal error was silent:\n%s", out)
	}
}
