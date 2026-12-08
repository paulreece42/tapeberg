package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"reflect"
	"syscall"
	"testing"
	"unsafe"
)

func TestMTOPRequestLayout(t *testing.T) {
	if got := unsafe.Sizeof(mtop{}); got != 8 {
		t.Fatalf("mtop size = %d, want 8 (short + padding + int)", got)
	}
	// _IOW('m', 1, struct mtop): write bit, 8-byte size, type 'm', nr 1.
	if got, want := uintptr(mtIOCTop), uintptr(0x40000000|(8<<16)|('m'<<8)|1); got != want {
		t.Fatalf("MTIOCTOP = %#x, want %#x", got, want)
	}
	if mtIOCTop != 0x40086d01 {
		t.Fatalf("MTIOCTOP = %#x, want the Linux amd64 value 0x40086d01", mtIOCTop)
	}
}

func TestTapeWriteSessionNumbersAndWrites(t *testing.T) {
	var ops []string
	old := writeTapeFilemarkOp
	writeTapeFilemarkOp = func(_ *os.File, op int16, count int32) error {
		ops = append(ops, fmt.Sprintf("%d/%d", op, count))
		return nil
	}
	defer func() { writeTapeFilemarkOp = old }()

	dir := t.TempDir()
	out, err := os.OpenFile(dir+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "TEST", fd: out, nextPhysical: 7, startPhysical: 7}
	for i := 0; i < 3; i++ {
		p, err := s.write(bytes.NewReader([]byte("abc")))
		if err != nil {
			t.Fatalf("write %d: %v", i+1, err)
		}
		if want := int64(7 + i); p != want {
			t.Fatalf("physical %d = %d, want %d", i+1, p, want)
		}
	}
	if !s.dirty {
		t.Fatal("writes should leave the session dirty until a flush")
	}
	if err := s.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	want := []string{
		fmt.Sprintf("%d/1", mtWEOFI),
		fmt.Sprintf("%d/1", mtWEOFI),
		fmt.Sprintf("%d/1", mtWEOFI),
		fmt.Sprintf("%d/0", mtWEOF),
	}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("filemark ops = %v, want %v", ops, want)
	}
	if s.dirty {
		t.Fatal("flush should clear dirty")
	}
	if s.files != 3 || s.nextPhysical != 10 {
		t.Fatalf("session state files=%d next=%d; want 3,10", s.files, s.nextPhysical)
	}
	if err := s.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	got, err := os.ReadFile(dir + "/tape")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abcabcabc" {
		t.Fatalf("tape bytes = %q, want %q", got, "abcabcabc")
	}
}

func TestTapeWriteSessionFlushFailureIsRetryable(t *testing.T) {
	fail := true
	old := writeTapeFilemarkOp
	writeTapeFilemarkOp = func(_ *os.File, op int16, _ int32) error {
		if op == mtWEOF && fail {
			return os.NewSyscallError("MTWEOF", syscall.EIO)
		}
		return nil
	}
	defer func() { writeTapeFilemarkOp = old }()

	dir := t.TempDir()
	out, err := os.OpenFile(dir+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "TEST", fd: out, nextPhysical: 1, startPhysical: 1}
	if _, err := s.write(bytes.NewReader([]byte("payload"))); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := s.flush(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("flush error = %v, want EIO", err)
	}
	if !s.dirty || s.fd == nil {
		t.Fatal("failed flush must leave the session dirty and open for retry")
	}
	fail = false
	if err := s.flush(); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	if s.dirty {
		t.Fatal("successful retry should clear dirty")
	}
	if err := s.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestTapeWriteSessionFilemarkFailureLeavesSessionOpen(t *testing.T) {
	old := writeTapeFilemarkOp
	writeTapeFilemarkOp = func(_ *os.File, op int16, _ int32) error {
		if op == mtWEOFI {
			return os.NewSyscallError("MTWEOFI", syscall.ENOSPC)
		}
		return nil
	}
	defer func() { writeTapeFilemarkOp = old }()

	dir := t.TempDir()
	out, err := os.OpenFile(dir+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "TEST", fd: out, nextPhysical: 3, startPhysical: 3}
	if _, err := s.write(bytes.NewReader([]byte("payload"))); !errors.Is(err, ErrTapeFull) {
		t.Fatalf("write error = %v, want ErrTapeFull", err)
	}
	if s.fd == nil {
		t.Fatal("write error must leave the session open so the caller can flush prior files")
	}
	if s.files != 0 || s.nextPhysical != 3 {
		t.Fatalf("failed write changed numbering: files=%d next=%d", s.files, s.nextPhysical)
	}
	if err := s.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestTapeWriteSessionCloseIdempotent(t *testing.T) {
	s := &tapeWriteSession{}
	if err := s.close(); err != nil {
		t.Fatalf("empty close: %v", err)
	}
	if err := s.close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

type countingChanger struct {
	loads   int
	unloads int
}

func (c *countingChanger) Load(string) error { c.loads++; return nil }
func (c *countingChanger) Unload() error     { c.unloads++; return nil }

func TestTapeSessionReleaseUnloadsOnce(t *testing.T) {
	ch := &countingChanger{}
	s := &tapeWriteSession{used: true}
	s.release(ch)
	s.release(ch)
	if ch.unloads != 1 {
		t.Fatalf("release unloaded %d times, want 1", ch.unloads)
	}
}
