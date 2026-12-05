package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"syscall"
	"unsafe"
)

// MTIOCTOP is _IOW('m', 1, struct mtop) on Linux: an 8-byte mtop
// (short mt_op, implicit padding, int mt_count).
const (
	mtWEOF   = 5
	mtWEOFI  = 35
	mtIOCTop = 0x40000000 | (8 << 16) | ('m' << 8) | 1
)

type mtop struct {
	Op    int16
	_     int16
	Count int32
}

// writeTapeFilemark is a seam for tests; production uses the MTWEOF ioctl.
// MTWEOF (not MTWEOFI) is intentional: MTWEOFI returns before the drive
// buffer is on tape, which would let the catalog claim data that a power
// loss can still lose. The kernel also marks the stream idle after a
// successful MTWEOF, so closing the fd does not add a second filemark.
var writeTapeFilemark = func(f *os.File) error {
	return ioctlFilemark(f, mtWEOF)
}

func ioctlFilemark(f *os.File, op int16) error {
	m := mtop{Op: op, Count: 1}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), uintptr(mtIOCTop), uintptr(unsafe.Pointer(&m)))
	if errno != 0 {
		name := "MTWEOF"
		if op == mtWEOFI {
			name = "MTWEOFI"
		}
		return os.NewSyscallError(name, errno)
	}
	return nil
}

// tapeWriteSession keeps one tape device open across a run of archive
// requests, writing one filemark per object/part instead of closing the
// device (and, on a robot, unloading the tape) for every file.
//
// The session is not safe for concurrent use; the worker is single-threaded
// for normal archives.
type tapeWriteSession struct {
	dev           string
	barcode       string
	fd            *os.File
	nextPhysical  int64
	startPhysical int64
	files         int
	used          bool // a normal archive path mounted a tape and owes an unload
}

func (s *tapeWriteSession) active() bool { return s != nil && s.fd != nil }

// start positions the loaded tape at EOD and opens one write session. The
// caller must have already loaded barcode.
func (s *tapeWriteSession) start(dev, barcode string) error {
	if s.fd != nil {
		return fmt.Errorf("tape session already active on %s", s.barcode)
	}
	s.used = true
	if err := mtRetry(dev, 5, "eod"); err != nil {
		return err
	}
	fn, err := tapeFileNumber(dev)
	if err != nil {
		return err
	}
	if fn < 0 {
		// Same recovery as writeTapeFile: force movement to re-establish
		// the position rather than guessing a physical file number.
		if err := mtRetry(dev, 5, "rewind"); err != nil {
			return err
		}
		if err := mtRetry(dev, 5, "eod"); err != nil {
			return err
		}
		if fn, err = tapeFileNumber(dev); err != nil {
			return err
		}
		if fn < 0 {
			return fmt.Errorf("cannot determine tape position after rewind+eod (status reports file -1)")
		}
	}
	out, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	s.dev = dev
	s.barcode = barcode
	s.fd = out
	s.nextPhysical = fn + 1
	s.startPhysical = fn + 1
	s.files = 0
	return nil
}

// write appends one file and its filemark. On success it returns the
// 1-based physical file position. Any error aborts the session: a partial
// file must never be cataloged, and the next session re-probes EOD.
func (s *tapeWriteSession) write(src string) (int64, error) {
	if s.fd == nil {
		return 0, fmt.Errorf("tape session is not open")
	}
	in, err := os.Open(src)
	if err != nil {
		s.abort()
		return 0, err
	}
	defer in.Close()
	if err := copyToTape(s.fd, in); err != nil {
		s.abort()
		if errors.Is(err, syscall.ENOSPC) {
			return 0, ErrTapeFull
		}
		return 0, err
	}
	if err := writeTapeFilemark(s.fd); err != nil {
		s.abort()
		if errors.Is(err, syscall.ENOSPC) {
			return 0, ErrTapeFull
		}
		return 0, err
	}
	physical := s.nextPhysical
	s.nextPhysical++
	s.files++
	return physical, nil
}

// close ends the data session. A successful MTWEOF marks the stream idle,
// so close does not append an extra filemark.
func (s *tapeWriteSession) close() error {
	if s == nil || s.fd == nil {
		return nil
	}
	fd := s.fd
	s.fd = nil
	err := fd.Close()
	if s.files > 0 {
		logf(slog.LevelInfo, "worker: %s: wrote %d file(s) in one tape session (physical %d-%d)", s.barcode, s.files, s.startPhysical, s.nextPhysical-1)
	}
	s.barcode = ""
	s.nextPhysical = 0
	s.startPhysical = 0
	s.files = 0
	return err
}

func (s *tapeWriteSession) abort() {
	_ = s.close()
}

// release closes the session and unloads a tape mounted by the normal
// archive path. EC manages its own DTEs.
func (s *tapeWriteSession) release(ch Changer) {
	if s == nil {
		return
	}
	_ = s.close()
	if s.used {
		if err := ch.Unload(); err != nil {
			logf(slog.LevelError, "worker: tape session cleanup unload failed: %v", err)
		}
		s.used = false
	}
}

func copyToTape(out io.Writer, in io.Reader) error {
	buf := make([]byte, tapeChunk)
	for {
		n, rerr := io.ReadFull(in, buf)
		if n > 0 {
			if _, err := out.Write(buf[:n]); err != nil {
				return err
			}
		}
		if rerr != nil {
			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				return nil
			}
			return rerr
		}
	}
}
