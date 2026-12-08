package main

import "log/slog"

const (
	defaultTapeFlushFiles = 200
	defaultTapeFlushBytes = int64(32_000_000_000) // CTA's default: 32 GB
)

// pendingArchive is one tape file written with an immediate filemark
// whose catalog/cache finalization is waiting on the next flush barrier.
type pendingArchive struct {
	req      ArchiveReq
	tape     *Tape
	physical int64
}

// archiveBatch is the CTA-style transaction boundary: writes accumulate
// with MTWEOFI, one MTWEOF 0 flush makes them durable, and only then are
// catalog rows/cache state finalized. The function fields are seams for
// tests; newArchiveBatch wires the real implementations.
type archiveBatch struct {
	pending    []pendingArchive
	bytes      int64
	flushFn    func() error
	finalizeFn func(pendingArchive) error
	abortFn    func(pendingArchive) error
}

func (b *archiveBatch) add(p pendingArchive) {
	b.pending = append(b.pending, p)
	b.bytes += p.req.Size
}

func (b *archiveBatch) due(cfg Config) bool {
	if len(b.pending) == 0 {
		return false
	}
	files, bytes := cfg.flushLimits()
	return len(b.pending) >= files || b.bytes >= bytes
}

// flush writes the durability barrier, then finalizes each pending
// placement in write order. A flush failure leaves the whole batch
// uncommitted; a finalize failure leaves the unfinalized suffix for
// abort/retry (already-finalized entries are removed as they complete).
func (b *archiveBatch) flush() error {
	if len(b.pending) == 0 {
		return nil
	}
	if b.flushFn != nil {
		logf(slog.LevelInfo, "worker: flushing %d file(s) (%d bytes)", len(b.pending), b.bytes)
		if err := b.flushFn(); err != nil {
			logf(slog.LevelError, "worker: flush FAILED: %v", err)
			return err
		}
		logf(slog.LevelInfo, "worker: flush complete (%d file(s), %d bytes)", len(b.pending), b.bytes)
	}
	for len(b.pending) > 0 {
		p := b.pending[0]
		if b.finalizeFn != nil {
			if err := b.finalizeFn(p); err != nil {
				logf(slog.LevelError, "worker: finalize FAILED for archive request %d: %v", p.req.ID, err)
				return err
			}
		}
		b.pending = b.pending[1:]
		b.bytes -= p.req.Size
	}
	b.bytes = 0
	return nil
}

// abort returns unfinalized requests to the pending queue. It is the
// safe outcome when the flush barrier failed or the worker is exiting:
// the cache copies stay in place and a later pass rewrites the files.
func (b *archiveBatch) abort() {
	for _, p := range b.pending {
		if b.abortFn != nil {
			if err := b.abortFn(p); err != nil {
				logf(slog.LevelError, "worker: requeue FAILED for archive request %d: %v", p.req.ID, err)
			}
		}
	}
	b.pending = nil
	b.bytes = 0
}

func (c Config) flushLimits() (files int, bytes int64) {
	files, bytes = c.TapeFlushFiles, c.TapeFlushBytes
	if files <= 0 {
		files = defaultTapeFlushFiles
	}
	if bytes <= 0 {
		bytes = defaultTapeFlushBytes
	}
	return files, bytes
}
