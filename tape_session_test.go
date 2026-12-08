package main

import (
	"bytes"
	"errors"
	"os"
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
	old := writeTapeFilemark
	writeTapeFilemark = func(*os.File) error { return nil }
	defer func() { writeTapeFilemark = old }()

	dir := t.TempDir()
	src := dir + "/src"
	if err := os.WriteFile(src, []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dir+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "TEST", fd: out, nextPhysical: 7, startPhysical: 7}
	p1, err := s.write(bytes.NewReader([]byte("abc")))
	if err != nil {
		t.Fatalf("first write: %v", err)
	}
	p2, err := s.write(bytes.NewReader([]byte("abc")))
	if err != nil {
		t.Fatalf("second write: %v", err)
	}
	if p1 != 7 || p2 != 8 {
		t.Fatalf("physical positions = %d,%d; want 7,8", p1, p2)
	}
	if s.files != 2 || s.nextPhysical != 9 {
		t.Fatalf("session state files=%d next=%d; want 2,9", s.files, s.nextPhysical)
	}
	if err := s.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	got, err := os.ReadFile(dir + "/tape")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abcabc" {
		t.Fatalf("tape bytes = %q, want %q", got, "abcabc")
	}
}

func TestTapeWriteSessionFilemarkFailureAborts(t *testing.T) {
	old := writeTapeFilemark
	writeTapeFilemark = func(*os.File) error {
		return os.NewSyscallError("MTWEOF", syscall.ENOSPC)
	}
	defer func() { writeTapeFilemark = old }()

	dir := t.TempDir()
	src := dir + "/src"
	if err := os.WriteFile(src, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dir+"/tape", os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	s := &tapeWriteSession{barcode: "TEST", fd: out, nextPhysical: 3, startPhysical: 3}
	if _, err := s.write(bytes.NewReader([]byte("payload"))); !errors.Is(err, ErrTapeFull) {
		t.Fatalf("write error = %v, want ErrTapeFull", err)
	}
	if s.fd != nil || s.nextPhysical != 0 || s.files != 0 {
		t.Fatalf("failed session not reset: fd=%v next=%d files=%d", s.fd != nil, s.nextPhysical, s.files)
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
