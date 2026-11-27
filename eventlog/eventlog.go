// Package eventlog implements the append-only log used to make the scheduler
// crash-restartable.
//
// The file starts with a header line carrying the format version:
//
//	GANGLOG v1
//
// Every following line is one record:
//
//	<payload-length> <crc32-of-payload-in-hex> <json-payload>
//
// The length and CRC make a torn final write detectable: a record whose line is
// unterminated, whose declared length does not match, or whose checksum does not
// match is ignored on recovery, and the file is truncated back to the end of
// the last complete record before any further append.
//
// Credentials are deliberately not part of the record format. See the design
// notes in the scheduler package.
package eventlog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Event type names. These are the only six kinds of record the scheduler emits.
const (
	TypeSubmit   = "submit"
	TypeReserve  = "reserve"
	TypeRollback = "rollback"
	TypeRun      = "run"
	TypeComplete = "complete"
	TypeCancel   = "cancel"
)

// HeaderPrefix is the literal prefix of the version header line.
const HeaderPrefix = "GANGLOG "

// CurrentVersion is the format the writer emits. Version 0 files are readable
// so that the compatibility rule for rollback records without a cooldown end
// can be exercised; versions above CurrentVersion are refused.
const CurrentVersion = 1

// Errors returned by Open.
var (
	// ErrUnsupportedVersion means the log was written by a newer format than
	// this implementation understands. The file is never modified.
	ErrUnsupportedVersion = errors.New("eventlog: unsupported format version")
	// ErrCorruptLog means a record other than the possibly-torn final record is
	// malformed.
	ErrCorruptLog = errors.New("eventlog: corrupt record")
	// ErrBadHeader means the file does not start with a version header.
	ErrBadHeader = errors.New("eventlog: missing or malformed header")
)

// Member is the on-disk description of a group member's demand.
type Member struct {
	CPUs   int `json:"cpus"`
	MemGiB int `json:"mem_gib"`
}

// Record is one logged event. Which fields are meaningful depends on Type.
type Record struct {
	Time  int64  `json:"t"`
	Type  string `json:"type"`
	Group string `json:"group"`

	// submit
	Priority           int      `json:"priority,omitempty"`
	ReservationSeconds int64    `json:"reservation_seconds,omitempty"`
	SubmitSeq          int64    `json:"seq,omitempty"`
	Members            []Member `json:"members,omitempty"`

	// reserve
	MemberIndex int    `json:"member"`
	Node        string `json:"node,omitempty"`
	CPUs        int    `json:"cpus,omitempty"`
	MemGiB      int    `json:"mem_gib,omitempty"`

	// rollback, cancel, complete
	Reason          string `json:"reason,omitempty"`
	HeldMembers     int    `json:"held_members,omitempty"`
	ReleasedCPUs    int    `json:"released_cpus,omitempty"`
	ReleasedMemGiB  int    `json:"released_mem_gib,omitempty"`
	CooldownEndTime *int64 `json:"cooldown_end,omitempty"`
}

// Log is an open append-only log. It is safe for concurrent use within one
// process, and exactly one Log handle should own a given path for writing;
// readers that only want to inspect the file should copy it first or use a
// separate handle and accept the current EOF.
type Log struct {
	mu      sync.Mutex
	f       *os.File
	path    string
	version int
	records []Record
	closed  bool
}

// Open opens path for reading and appending, creating it with a fresh header
// if it is empty or does not exist. It replays all complete records and
// truncates the file back to the end of the last complete record if the final
// record was torn.
//
// If the header carries a version above CurrentVersion, Open returns
// ErrUnsupportedVersion and leaves the file byte-for-byte unchanged.
func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	l := &Log{f: f, path: path}
	if err := l.replay(); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

func (l *Log) replay() error {
	data, err := io.ReadAll(l.f)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		l.version = CurrentVersion
		if err := l.writeHeader(); err != nil {
			return err
		}
		return nil
	}

	headerEnd := strings.IndexByte(string(data), '\n')
	if headerEnd < 0 {
		return fmt.Errorf("%w: unterminated header", ErrBadHeader)
	}
	header := string(data[:headerEnd])
	rest, ok := strings.CutPrefix(header, HeaderPrefix)
	if !ok {
		return fmt.Errorf("%w: %q", ErrBadHeader, header)
	}
	ver, ok := strings.CutPrefix(rest, "v")
	if !ok {
		return fmt.Errorf("%w: %q", ErrBadHeader, header)
	}
	version, err := strconv.Atoi(ver)
	if err != nil {
		return fmt.Errorf("%w: %q", ErrBadHeader, header)
	}
	if version > CurrentVersion {
		return fmt.Errorf("%w: v%d (supported up to v%d)", ErrUnsupportedVersion, version, CurrentVersion)
	}
	l.version = version

	// Split the body into candidate records so that only the final one can be
	// treated leniently as a torn write. A record is complete only when its
	// terminating newline is present, so a write cut at any byte — including
	// the newline itself — leaves the tail incomplete.
	type span struct {
		start, end int // absolute offsets; text is data[start:end]
		terminated bool
	}
	body := data[headerEnd+1:]
	base := headerEnd + 1
	var spans []span
	for off := 0; off < len(body); {
		nl := bytes.IndexByte(body[off:], '\n')
		if nl < 0 {
			spans = append(spans, span{base + off, base + len(body), false})
			break
		}
		spans = append(spans, span{base + off, base + off + nl, true})
		off += nl + 1
	}

	truncateAt := -1
	for i, sp := range spans {
		last := i == len(spans)-1
		if last && !sp.terminated {
			truncateAt = sp.start
			break
		}
		rec, err := decodeRecord(string(data[sp.start:sp.end]))
		if err != nil {
			// Only a physically incomplete tail is a torn write. A record whose
			// length and checksum are intact but whose contents are unknown is a
			// hard error even at the end of the file.
			if last && errors.Is(err, errTorn) {
				truncateAt = sp.start
				break
			}
			return fmt.Errorf("%w: record %d: %v", ErrCorruptLog, i+1, err)
		}
		l.records = append(l.records, rec)
	}
	if truncateAt >= 0 {
		if err := l.f.Truncate(int64(truncateAt)); err != nil {
			return err
		}
	}
	// Reading an older file upgrades its header in place to the current
	// version, so records appended below are announced under the format they
	// actually use. Older versions carry no framing the decoder cannot read, so
	// rewriting only the first line is safe.
	if version < CurrentVersion {
		l.version = CurrentVersion
		if _, err := l.f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if _, err := l.f.WriteString(PrefixVersion(l.version) + "\n"); err != nil {
			return err
		}
		if _, err := l.f.Seek(0, io.SeekEnd); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) writeHeader() error {
	_, err := l.f.WriteString(PrefixVersion(l.version) + "\n")
	return err
}

// PrefixVersion renders the header line prefix for a version, without the
// trailing newline. It is exported so tests can build legacy files.
func PrefixVersion(v int) string { return fmt.Sprintf("%sv%d", HeaderPrefix, v) }

// Encode renders one record as the bytes that are appended to the log,
// including the trailing newline. It is exported so tests can build legacy and
// torn files without reimplementing the framing.
func Encode(r Record) ([]byte, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	sum := crc32.ChecksumIEEE(payload)
	return []byte(fmt.Sprintf("%d %08x %s\n", len(payload), sum, payload)), nil
}

// errTorn marks a record that is physically incomplete, i.e. a write that was
// cut short. Only this class of failure may be silently truncated on recovery.
var errTorn = errors.New("torn record")

func decodeRecord(line string) (Record, error) {
	var rec Record
	parts := strings.SplitN(line, " ", 3)
	if len(parts) != 3 {
		return rec, fmt.Errorf("%w: malformed framing", errTorn)
	}
	n, err := strconv.Atoi(parts[0])
	if err != nil || n < 0 {
		return rec, fmt.Errorf("%w: malformed length", errTorn)
	}
	want, err := strconv.ParseUint(parts[1], 16, 32)
	if err != nil {
		return rec, fmt.Errorf("%w: malformed checksum", errTorn)
	}
	payload := parts[2]
	if len(payload) != n {
		return rec, fmt.Errorf("%w: payload length %d, declared %d", errTorn, len(payload), n)
	}
	if crc32.ChecksumIEEE([]byte(payload)) != uint32(want) {
		return rec, fmt.Errorf("%w: checksum mismatch", errTorn)
	}
	// From here the record is intact; any problem below is not a torn write.
	if err := json.Unmarshal([]byte(payload), &rec); err != nil {
		return rec, fmt.Errorf("json: %v", err)
	}
	switch rec.Type {
	case TypeSubmit, TypeReserve, TypeRollback, TypeRun, TypeComplete, TypeCancel:
	default:
		return rec, fmt.Errorf("unknown record type %q", rec.Type)
	}
	return rec, nil
}

// Append writes one record and fsyncs the file so that a crash-consistent
// recovery sees it. It returns an error if the log is closed.
func (l *Log) Append(r Record) error {
	enc, err := Encode(r)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.New("eventlog: log is closed")
	}
	if _, err := l.f.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	if _, err := l.f.Write(enc); err != nil {
		return err
	}
	l.records = append(l.records, r)
	return l.f.Sync()
}

// Records returns a copy of the complete records replayed by Open plus every
// record appended since. It does not reread the file.
func (l *Log) Records() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Record, len(l.records))
	copy(out, l.records)
	return out
}

// Version returns the format version of the opened file.
func (l *Log) Version() int { return l.version }

// Close closes the underlying file. Appending afterwards fails.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.f.Close()
}
