package main

import (
	"context"
	"io"
	"log/slog"
	"os"
)

// deleteCacheLogged removes a staged/restored cache object and records
// failures instead of letting them disappear into an ignored error.
// Routine successes are DEBUG; failures are WARN so the cron/service
// logs show when the catalog no longer points at bytes that are still
// occupying the cache.
func deleteCacheLogged(ctx context.Context, c Cache, locator, reason string) error {
	if locator == "" {
		return nil
	}
	if err := c.Delete(ctx, locator); err != nil {
		logf(slog.LevelWarn, "cache: delete %s FAILED (%s): %v", locator, reason, err)
		return err
	}
	logf(slog.LevelDebug, "cache: deleted %s (%s)", locator, reason)
	return nil
}

// removeScratchLogged is the local-file equivalent for temporary EC,
// restore, and repack files. Missing files are already in the desired
// state; every other failure is visible.
func removeScratchLogged(path, reason string) error {
	if path == "" {
		return nil
	}
	err := os.Remove(path)
	if err == nil {
		logf(slog.LevelDebug, "cleanup: removed %s (%s)", path, reason)
		return nil
	}
	if os.IsNotExist(err) {
		return nil
	}
	logf(slog.LevelWarn, "cleanup: remove %s FAILED (%s): %v", path, reason, err)
	return err
}

func unloadLogged(ch Changer, reason string) {
	if ch == nil {
		return
	}
	if err := ch.Unload(); err != nil {
		logf(slog.LevelWarn, "worker: unload FAILED (%s): %v", reason, err)
		return
	}
	logf(slog.LevelDebug, "worker: tape unloaded (%s)", reason)
}

func unloadDTELogged(ch MultiDriveChanger, dte int, reason string) {
	if ch == nil {
		return
	}
	if err := ch.UnloadDTE(dte); err != nil {
		logf(slog.LevelWarn, "worker: unload DTE %d FAILED (%s): %v", dte, reason, err)
		return
	}
	logf(slog.LevelDebug, "worker: DTE %d unloaded (%s)", dte, reason)
}

var notifyDeliver = func(n *Notifier, text string) error { return n.Notify(text) }

func notifyLogged(n *Notifier, text string) {
	if n == nil || !n.Enabled() {
		return
	}
	if err := notifyDeliver(n, text); err != nil {
		logf(slog.LevelWarn, "notify FAILED: %v", err)
		return
	}
	logf(slog.LevelDebug, "notify: delivered via %s", n.Channels())
}

func closeLogged(c io.Closer, what string) {
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		logf(slog.LevelWarn, "%s close FAILED: %v", what, err)
		return
	}
	logf(slog.LevelDebug, "%s closed", what)
}
