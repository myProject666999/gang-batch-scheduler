package eventlog_test

import (
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gang-batch-scheduler/eventlog"
)

func tempLog(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "gang.log")
}

func TestHeaderHasVersion(t *testing.T) {
	path := tempLog(t)
	l, err := eventlog.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != eventlog.PrefixVersion(eventlog.CurrentVersion)+"\n" {
		t.Fatalf("header = %q", data)
	}
}

func TestRecordCarriesLengthAndChecksum(t *testing.T) {
	path := tempLog(t)
	l, err := eventlog.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	rec := eventlog.Record{Time: 5, Type: eventlog.TypeSubmit, Group: "G", Priority: 3}
	if err := l.Append(rec); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected header + 1 record, got %q", lines)
	}
	parts := strings.SplitN(lines[1], " ", 3)
	if len(parts) != 3 {
		t.Fatalf("record line not framed: %q", lines[1])
	}
	if parts[0] == "" || parts[1] == "" || parts[2] == "" {
		t.Fatalf("record fields empty: %q", lines[1])
	}
	got := l.Records()[0]
	if got.Time != rec.Time || got.Type != rec.Type || got.Group != rec.Group || got.Priority != rec.Priority {
		t.Fatalf("roundtrip mismatch: %+v vs %+v", got, rec)
	}
}

func TestChecksumMismatchIsCorruptNotTorn(t *testing.T) {
	path := tempLog(t)
	l, err := eventlog.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, typ := range []string{eventlog.TypeSubmit, eventlog.TypeReserve} {
		if err := l.Append(eventlog.Record{Time: int64(i), Type: typ, Group: "G"}); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the checksum of the first record (the second line). A second
	// complete record follows it, so this must be a hard error rather than a
	// silent truncation of the tail.
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("want header + 2 records, got %d lines", len(lines))
	}
	fields := strings.SplitN(lines[1], " ", 3)
	fields[1] = "deadbeef"
	lines[1] = strings.Join(fields, " ")
	bad := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := eventlog.Open(path); !errors.Is(err, eventlog.ErrCorruptLog) {
		t.Fatalf("expected ErrCorruptLog, got %v", err)
	}
}

func TestOlderVersionAccepted(t *testing.T) {
	path := tempLog(t)
	var b []byte
	b = append(b, []byte(eventlog.PrefixVersion(0)+"\n")...)
	enc, err := eventlog.Encode(eventlog.Record{Time: 7, Type: eventlog.TypeSubmit, Group: "G", SubmitSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	b = append(b, enc...)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := eventlog.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// Reading an older file upgrades its header, so new records are announced
	// under the format they actually use, while the old records stay readable.
	if l.Version() != eventlog.CurrentVersion {
		t.Fatalf("version = %d, want %d after upgrade", l.Version(), eventlog.CurrentVersion)
	}
	if recs := l.Records(); len(recs) != 1 || recs[0].Group != "G" {
		t.Fatalf("records = %+v", recs)
	}
	if err := l.Append(eventlog.Record{Time: 9, Type: eventlog.TypeRun, Group: "G"}); err != nil {
		t.Fatal(err)
	}
	if recs := l.Records(); len(recs) != 2 {
		t.Fatalf("records after append = %+v", recs)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := eventlog.PrefixVersion(eventlog.CurrentVersion) + "\n"; !strings.HasPrefix(string(data), want) {
		t.Fatalf("header not upgraded in place: %q", string(data)[:len(want)+5])
	}
}

func TestUnknownRecordTypeRejected(t *testing.T) {
	path := tempLog(t)
	var b []byte
	b = append(b, []byte(eventlog.PrefixVersion(eventlog.CurrentVersion)+"\n")...)
	payload := []byte(`{"t":1,"type":"mystery","group":"G"}`)
	sum := crc32.ChecksumIEEE(payload)
	line := fmt.Sprintf("%d %08x %s\n", len(payload), sum, payload)
	b = append(b, []byte(line)...)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := eventlog.Open(path); !errors.Is(err, eventlog.ErrCorruptLog) {
		t.Fatalf("expected ErrCorruptLog, got %v", err)
	}
}
