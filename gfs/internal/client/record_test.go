package client

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

// encode builds a record by hand, the same way AppendRecord does.
func encode(id uint64, payload string) []byte {
	rec := make([]byte, recordHeader+len(payload))
	copy(rec, recordMagic)
	binary.BigEndian.PutUint32(rec[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint64(rec[12:20], id)
	copy(rec[20:], payload)
	binary.BigEndian.PutUint32(rec[8:12], crc32.ChecksumIEEE(rec[12:]))
	return rec
}

// A file with padding, a torn fragment and a duplicate still parses to the
// three real records, once each, in order.
func TestParseRecordsSkipsJunk(t *testing.T) {
	a, b, c := encode(1, "alpha"), encode(2, "bravo"), encode(3, "charlie")

	var file []byte
	file = append(file, a...)
	file = append(file, make([]byte, 37)...) // padding
	file = append(file, b[:len(b)-3]...)     // torn fragment of b
	file = append(file, b...)                // the retry that worked
	file = append(file, a...)                // duplicate of a
	file = append(file, c...)

	got := parseRecords(file)
	want := []string{"alpha", "bravo", "charlie"}
	if len(got) != len(want) {
		t.Fatalf("got %d records: %q", len(got), got)
	}
	for i := range want {
		if !bytes.Equal(got[i], []byte(want[i])) {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestParseRecordsRejectsBadChecksum(t *testing.T) {
	r := encode(9, "payload")
	r[len(r)-1] ^= 0xFF // flip bits in the payload
	if got := parseRecords(r); len(got) != 0 {
		t.Fatalf("corrupt record was accepted: %q", got)
	}
}
