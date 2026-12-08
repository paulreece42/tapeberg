package main

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestArchiveBatchFlushPrecedesFinalize(t *testing.T) {
	var events []string
	b := &archiveBatch{
		pending: []pendingArchive{
			{req: ArchiveReq{ID: 1, Size: 10}, physical: 7},
			{req: ArchiveReq{ID: 2, Size: 20}, physical: 8},
		},
		bytes: 30,
		flushFn: func() error {
			events = append(events, "flush")
			return nil
		},
		finalizeFn: func(p pendingArchive) error {
			events = append(events, fmt.Sprintf("finalize-%d@%d", p.req.ID, p.physical))
			return nil
		},
		abortFn: func(pendingArchive) error { return nil },
	}
	if err := b.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	want := []string{"flush", "finalize-1@7", "finalize-2@8"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if len(b.pending) != 0 || b.bytes != 0 {
		t.Fatalf("batch not reset: pending=%d bytes=%d", len(b.pending), b.bytes)
	}
}

func TestArchiveBatchFlushErrorLeavesBatchUncommitted(t *testing.T) {
	boom := errors.New("flush failed")
	finalized := 0
	b := &archiveBatch{
		pending: []pendingArchive{{req: ArchiveReq{ID: 1}, physical: 3}},
		bytes:   10,
		flushFn: func() error { return boom },
		finalizeFn: func(pendingArchive) error {
			finalized++
			return nil
		},
		abortFn: func(pendingArchive) error { return nil },
	}
	if err := b.flush(); !errors.Is(err, boom) {
		t.Fatalf("flush error = %v, want %v", err, boom)
	}
	if finalized != 0 {
		t.Fatalf("finalize called %d times before a successful flush", finalized)
	}
	if len(b.pending) != 1 || b.bytes != 10 {
		t.Fatalf("failed flush must leave batch intact: pending=%d bytes=%d", len(b.pending), b.bytes)
	}
}

func TestArchiveBatchDue(t *testing.T) {
	byFiles := Config{TapeFlushFiles: 2, TapeFlushBytes: 1_000_000}
	b := &archiveBatch{}
	b.add(pendingArchive{req: ArchiveReq{Size: 40}})
	if b.due(byFiles) {
		t.Fatal("one file / 40 bytes should not flush a 2-file batch")
	}
	b.add(pendingArchive{req: ArchiveReq{Size: 60}})
	if !b.due(byFiles) {
		t.Fatal("file-count threshold should flush the batch")
	}

	byBytes := Config{TapeFlushFiles: 100, TapeFlushBytes: 100}
	b = &archiveBatch{}
	b.add(pendingArchive{req: ArchiveReq{Size: 40}})
	if b.due(byBytes) {
		t.Fatal("40 bytes should not flush a 100-byte batch")
	}
	b.add(pendingArchive{req: ArchiveReq{Size: 60}})
	if !b.due(byBytes) {
		t.Fatal("byte threshold should flush the batch")
	}
}

func TestArchiveBatchAbortRequeuesPending(t *testing.T) {
	var requeued []int64
	b := &archiveBatch{
		pending: []pendingArchive{
			{req: ArchiveReq{ID: 11}},
			{req: ArchiveReq{ID: 12}},
		},
		bytes: 50,
		abortFn: func(p pendingArchive) error {
			requeued = append(requeued, p.req.ID)
			return nil
		},
	}
	b.abort()
	if !reflect.DeepEqual(requeued, []int64{11, 12}) {
		t.Fatalf("requeued = %v, want [11 12]", requeued)
	}
	if len(b.pending) != 0 || b.bytes != 0 {
		t.Fatalf("abort should clear the batch: pending=%d bytes=%d", len(b.pending), b.bytes)
	}
}
