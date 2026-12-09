// Changers: how a tape gets into and out of the drive.
//
// Two implementations:
//   - RobotChanger drives a real (or virtual) autochanger via mtx.
//   - ManualChanger prompts a human through a file and blocks until they
//     acknowledge with `tapeberg ack` — the homelab single-drive mode.
package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	promptFile = "prompt"
	ackFile    = "ack"
)

type Changer interface {
	Load(barcode string) error
	Unload() error
}

// MultiDriveChanger is what a robot with several drives offers: tapes
// can sit in different DTEs at once, so RAIT shards stream in parallel.
type MultiDriveChanger interface {
	Changer
	LoadInto(barcode string, dte int) error
	UnloadDTE(dte int) error
}

// ---------- robot ----------

type RobotChanger struct {
	Dev string
}

var slotTagRe = regexp.MustCompile(`Storage Element (\d+):Full :VolumeTag=(\S+)`)

// discoverChangerDevice finds the sg node of the mediumx device via
// lsscsi (sg numbering reshuffles across mhvtl restarts — never hardcode).
func discoverChangerDevice() (string, error) {
	out, err := exec.Command("lsscsi", "-g").Output()
	if err != nil {
		return "", fmt.Errorf("lsscsi: %w", err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 && f[1] == "mediumx" {
			return f[len(f)-1], nil
		}
	}
	return "", fmt.Errorf("no mediumx (changer) device found — is the library up?")
}

func NewRobotChanger(dev string) (*RobotChanger, error) {
	if dev == "" {
		var err error
		if dev, err = discoverChangerDevice(); err != nil {
			return nil, err
		}
	}
	return &RobotChanger{Dev: dev}, nil
}

func (r *RobotChanger) slotFor(barcode string) (int, error) {
	out, err := exec.Command("mtx", "-f", r.Dev, "status").CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("mtx status %s: %w: %s", r.Dev, err, strings.TrimSpace(string(out)))
	}
	for _, m := range slotTagRe.FindAllStringSubmatch(string(out), -1) {
		if m[2] == barcode {
			return strconv.Atoi(m[1])
		}
	}
	return 0, fmt.Errorf("barcode %s not in changer %s", barcode, r.Dev)
}

func (r *RobotChanger) Load(barcode string) error {
	// Idempotent: multipart restores walk part sequences that can sit
	// on the same tape; reloading an already-loaded tape errors. And
	// switching tapes unloads the current one first (a library can
	// only hold one).
	cur, err := r.loadedBarcode()
	if err == nil && cur == barcode {
		return nil
	}
	if err == nil && cur != "" {
		if uerr := r.Unload(); uerr != nil {
			return uerr
		}
	}
	slot, err := r.slotFor(barcode)
	if err != nil {
		return err
	}
	if out, err := exec.Command("mtx", "-f", r.Dev, "load", strconv.Itoa(slot)).CombinedOutput(); err != nil {
		return fmt.Errorf("mtx load %d: %w: %s", slot, err, strings.TrimSpace(string(out)))
	}
	time.Sleep(time.Second) // mount settle (rig-verified race)
	return nil
}

// loadedBarcode reports the volume tag in the drive ("" if empty),
// parsed from mtx status's Data Transfer Element line. Formats vary —
// "VolumeTag = X", "VolumeTag= X", "VolumeTag=X" — so parse loosely.
func (r *RobotChanger) loadedBarcode() (string, error) {
	out, err := exec.Command("mtx", "-f", r.Dev, "status").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("mtx status: %w: %s", err, strings.TrimSpace(string(out)))
	}
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.Contains(line, "Data Transfer Element") {
			continue
		}
		if i := strings.Index(line, "VolumeTag"); i >= 0 {
			tag := strings.TrimSpace(strings.TrimLeft(line[i+len("VolumeTag"):], "= 	"))
			if tag == "" {
				return "", nil
			}
			return strings.Fields(tag)[0], nil
		}
	}
	return "", nil
}

func (r *RobotChanger) Unload() error {
	if out, err := exec.Command("mtx", "-f", r.Dev, "unload").CombinedOutput(); err != nil {
		return fmt.Errorf("mtx unload: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// loadedBarcodeIn reports the volume tag in data transfer element dte.
func (r *RobotChanger) loadedBarcodeIn(dte int) (string, error) {
	out, err := exec.Command("mtx", "-f", r.Dev, "status").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("mtx status: %w: %s", err, strings.TrimSpace(string(out)))
	}
	want := fmt.Sprintf("Data Transfer Element %d:", dte)
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), want) {
			continue
		}
		if i := strings.Index(line, "VolumeTag"); i >= 0 {
			tag := strings.TrimSpace(strings.TrimLeft(line[i+len("VolumeTag"):], "= 	"))
			if tag == "" {
				return "", nil
			}
			return strings.Fields(tag)[0], nil
		}
		return "", nil
	}
	return "", nil
}

// LoadInto loads barcode into a specific data transfer element, so
// several shard tapes can sit in the library at once (RAIT stripes).
// Idempotent per DTE: a tape already in place stays put (no
// unload/reload churn between batches reusing the same tape), and a
// DTE holding a different tape has just that tape evicted first —
// callers never manage DTE occupancy themselves.
func (r *RobotChanger) LoadInto(barcode string, dte int) error {
	cur, err := r.loadedBarcodeIn(dte)
	if err == nil && cur == barcode {
		return nil // already there
	}
	if err == nil && cur != "" {
		// A drive holds one cartridge: evict the current occupant of
		// this DTE (and only this one) or the load fails.
		if uerr := r.UnloadDTE(dte); uerr != nil {
			return uerr
		}
	}
	slot, err := r.slotFor(barcode)
	if err != nil {
		return err
	}
	if out, err := exec.Command("mtx", "-f", r.Dev, "load", strconv.Itoa(slot), strconv.Itoa(dte)).CombinedOutput(); err != nil {
		return fmt.Errorf("mtx load %d dte %d: %w: %s", slot, dte, err, strings.TrimSpace(string(out)))
	}
	time.Sleep(time.Second) // mount settle (rig-verified race)
	return nil
}

func (r *RobotChanger) UnloadDTE(dte int) error {
	// mtx's unload is "unload [<slotnum>] [<drivenum>]" — the slot
	// defaults to drive 0's origin, so a specific drive needs its
	// tape's home slot spelled out (it is parsed from the element
	// line: "Data Transfer Element 1:Full (Storage Element 5 Loaded)").
	if cur, err := r.loadedBarcodeIn(dte); err == nil && cur == "" {
		return nil // nothing loaded
	}
	out, err := exec.Command("mtx", "-f", r.Dev, "status").CombinedOutput()
	if err != nil {
		return fmt.Errorf("mtx status: %w: %s", err, strings.TrimSpace(string(out)))
	}
	originRe := regexp.MustCompile(
		fmt.Sprintf(`Data Transfer Element %d:Full \(Storage Element (\d+) Loaded\)`, dte))
	m := originRe.FindStringSubmatch(string(out))
	if m == nil {
		return fmt.Errorf("cannot find origin slot for DTE %d — unload it by hand", dte)
	}
	if out, err := exec.Command("mtx", "-f", r.Dev, "unload", m[1], strconv.Itoa(dte)).CombinedOutput(); err != nil {
		return fmt.Errorf("mtx unload %s %d: %w: %s", m[1], dte, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// ---------- manual (the human is the robot arm) ----------

type ManualChanger struct {
	AckDir string
	Drive  string
	Notify *Notifier // optional: ping a human when their hands are needed

	// confirmPoll / confirmWindow shape the MAM-unavailable confirm
	// loop in Load (defaults 30s / 1h); tests shorten both.
	confirmPoll   time.Duration
	confirmWindow time.Duration
}

// notify pings the human on every configured channel (best effort).
func (m *ManualChanger) notify(text string) {
	if m.Notify == nil || !m.Notify.Enabled() {
		return
	}
	if err := m.Notify.Notify(text); err != nil {
		logf(slog.LevelInfo, "manual-changer notify: %v", err)
	}
}

func (m *ManualChanger) writePrompt(text string) error {
	if err := os.MkdirAll(m.AckDir, 0o755); err != nil {
		return err
	}
	os.Remove(m.AckDir + "/" + ackFile) // stale acks from a previous prompt
	return os.WriteFile(m.AckDir+"/"+promptFile, []byte(text), 0o644)
}

func (m *ManualChanger) waitAck(want string) error {
	ack := m.AckDir + "/" + ackFile
	deadline := time.Now().Add(time.Hour)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(ack); err == nil && strings.TrimSpace(string(b)) == want {
			os.Remove(ack)
			os.Remove(m.AckDir + "/" + promptFile)
			return nil
		}
		time.Sleep(2 * time.Second)
	}
	return fmt.Errorf("no manual-changer ack for %q within an hour — giving up", want)
}

// readBarcode is the drive-MAM reader the changer's load verification
// goes through; a package var so tests can stand in for the drive.
var readBarcode = readDriveBarcode

// tapeLoaded reports whether a tape sits in the drive (mt status: the
// DR_OPEN bit means empty/door-open; a loaded tape reports ONLINE).
func (m *ManualChanger) tapeLoaded() bool {
	out, _ := exec.Command("mt", "-f", m.Drive, "status").CombinedOutput()
	s := string(out)
	return !strings.Contains(s, "DR_OPEN") && strings.Contains(s, "ONLINE")
}

// eject rewinds and retracts the tape so the human can insert another.
func (m *ManualChanger) eject() {
	if out, err := exec.Command("mt", "-f", m.Drive, "rewind").CombinedOutput(); err != nil {
		logf(slog.LevelError, "MANUAL CHANGER: rewind before eject failed: %s: %v", strings.TrimSpace(string(out)), err)
	}
	if out, err := exec.Command("mt", "-f", m.Drive, "offline").CombinedOutput(); err != nil {
		// Not fatal — the load prompt asks the human to eject by hand.
		logf(slog.LevelError, "MANUAL CHANGER: auto-eject failed (%s: %v) — please eject by hand", strings.TrimSpace(string(out)), err)
	}
}

func (m *ManualChanger) Load(barcode string) error {
	// Ask the DRIVE, not the catalog: LTO cartridges report their own
	// barcode via READ ATTRIBUTE (MAM 0x0806), so we know exactly which
	// tape is loaded. Same tape = no swap, no ping, no prompt.
	if cur := readBarcode(m.Drive); cur == barcode {
		logf(slog.LevelWarn, "MANUAL CHANGER: drive reports %s already loaded — no swap needed", cur)
		return nil
	} else if cur != "" {
		logf(slog.LevelWarn, "MANUAL CHANGER: drive reports %s, need %s — ejecting to make room", cur, barcode)
		m.eject()
	} else if m.tapeLoaded() {
		// A tape is physically in the drive but its barcode is unreadable
		// (unreadable CM, or a non-LTO cart). Eject so the human picks.
		logf(slog.LevelWarn, "MANUAL CHANGER: unknown tape in %s — ejecting to make room for %s", m.Drive, barcode)
		m.eject()
	}
	if err := m.writePrompt(fmt.Sprintf(
		`ACTION: load
TAPE: %s
DRIVE: %s

Insert tape %s into the drive, then acknowledge:
  tapeberg ack %s
`, barcode, m.Drive, barcode, barcode)); err != nil {
		return err
	}
	logf(slog.LevelWarn, "MANUAL CHANGER: load %s into %s — waiting for 'tapeberg ack %s'", barcode, m.Drive, barcode)
	m.notify(fmt.Sprintf("🧊 Tapeberg: load tape %s into drive %s, then run: tapeberg ack %s", barcode, m.Drive, barcode))
	if err := m.waitAck(barcode); err != nil {
		return err
	}
	// The drive verifies the human put in the RIGHT tape.
	return m.confirmLoaded(barcode)
}

// confirmLoaded verifies the requested tape is actually the one in the
// drive after the operator acks the load. The MAM read is the only
// automatic proof; when it cannot be read (unreadable cartridge
// memory, non-LTO cart, transient drive state), the changer NEVER
// proceeds on trust (issue #57 — a mis-load with a dead MAM would
// write this job to the wrong medium silently, the exact scenario the
// drive-verify step exists to prevent). It re-reads the MAM every
// confirmPoll (default 30s) and additionally accepts a FRESH
// `tapeberg ack <barcode>` as the operator's explicit, repeated
// confirmation that their hands put in the right tape; an operator
// recovery path (cart reseated, CM comes back) is picked up on the
// next read. Silence for confirmWindow (default 1h) gives up without
// writing anything.
func (m *ManualChanger) confirmLoaded(barcode string) error {
	poll, window := m.confirmPoll, m.confirmWindow
	if poll <= 0 {
		poll = 30 * time.Second
	}
	if window <= 0 {
		window = time.Hour
	}
	for {
		switch after := readBarcode(m.Drive); {
		case after == barcode:
			logf(slog.LevelWarn, "MANUAL CHANGER: drive confirms %s loaded", barcode)
			return nil
		case after == "":
			// Loud confirm loop, not trust (issue #57).
		default:
			return fmt.Errorf("wrong tape loaded: drive reports %s, wanted %s — remove it and re-run", after, barcode)
		}
		logf(slog.LevelWarn, `MANUAL CHANGER: warning — cannot read loaded barcode (MAM unavailable)
MANUAL CHANGER: confirming %s is in %s needs either a repaired MAM read or a fresh 'tapeberg ack %s'
MANUAL CHANGER: wrong tape? eject and load %s — re-polling every %s, giving up in %s`, barcode, m.Drive, barcode, barcode, poll, window)
		m.notify(fmt.Sprintf("🧊 Tapeberg: MAM unreadable in %s — confirm %s with 'tapeberg ack %s' (wrong tape = eject), or it gives up in %s", m.Drive, barcode, barcode, window))
		deadline := time.Now().Add(window)
		for time.Now().Before(deadline) {
			time.Sleep(poll)
			if r := readBarcode(m.Drive); r != "" {
				break // outer loop re-evaluates: match, wrong tape, or still unreadable
			}
			if b, err := os.ReadFile(m.AckDir + "/" + ackFile); err == nil && strings.TrimSpace(string(b)) == barcode {
				os.Remove(m.AckDir + "/" + ackFile)
				os.Remove(m.AckDir + "/" + promptFile)
				logf(slog.LevelWarn, "MANUAL CHANGER: operator re-acked %s while MAM unreadable — proceeding (explicit repeated confirmation, issue #57)", barcode)
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cannot read loaded barcode for %s (MAM unavailable) and no fresh 'tapeberg ack %s' within %s — giving up", barcode, barcode, window)
		}
	}
}

func (m *ManualChanger) Unload() error {
	// Deliberate no-op: manual mode leaves the tape in the drive between
	// jobs — no "please remove the tape" pings. The next Load() reads the
	// drive's barcode and only ejects (mt offline) when a DIFFERENT tape
	// is needed.
	return nil
}
