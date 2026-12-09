// to skip padding (because padding is noise, for designing every chunk together we added padding, check start of append.go)
package client

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

//a file written by appenders can hold:
//- padding
//- garbage / fragments where an append failed on some replicas
//- the same record twice, when a failed append was retried

// magic: fixed "GFSR", a cheap first test for "a record starts here".
// crc32: checksum over id+payload, the real test.
// id:    random 64-bit number, unique per record, for de-duplication.
var recordMagic = []byte("GFSR")

const recordHeader = 20 // magic 4 + length 4 + crc 4 + id 8

// appendRecord wraps payload in a record and appends it. even if the append is retried, the record is still valid.
func (c *Client) AppendRecord(path string, payload []byte) error {
	var idBytes [8]byte
	rand.Read(idBytes[:])

	rec := make([]byte, recordHeader+len(payload))
	copy(rec[0:4], recordMagic)
	binary.BigEndian.PutUint32(rec[4:8], uint32(len(payload)))
	copy(rec[12:20], idBytes[:])
	copy(rec[20:], payload)
	// The checksum covers id+payload (bytes 12 onward), written into 8:12.
	binary.BigEndian.PutUint32(rec[8:12], crc32.ChecksumIEEE(rec[12:]))

	if len(rec) > int(c.cfg.MaxAppendSize()) {
		return fmt.Errorf("record of %d bytes (with header) exceeds max append size", len(rec))
	}
	_, err := c.Append(path, rec)
	return err
}

func (c *Client) ReadRecords(path string) ([][]byte, error) {
	data, err := c.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseRecords(data), nil
}

// ParseRecords scans the bytes for valid records
func parseRecords(data []byte) [][]byte {
	var out [][]byte
	seen := make(map[uint64]bool)

	for p := 0; p+recordHeader <= len(data); {
		if !bytes.Equal(data[p:p+4], recordMagic) {
			p++
			continue
		}
		n := int(binary.BigEndian.Uint32(data[p+4 : p+8]))
		end := p + recordHeader + n
		if n < 0 || end > len(data) {
			p++ // length runs past the data: not a real record
			continue
		}
		sum := binary.BigEndian.Uint32(data[p+8 : p+12])
		if crc32.ChecksumIEEE(data[p+12:end]) != sum {
			p++ // fragment or garbage that happened to start with "GFSR"
			continue
		}

		id := binary.BigEndian.Uint64(data[p+12 : p+20])
		if !seen[id] { // a retried append can leave a duplicate: keep the first
			seen[id] = true
			out = append(out, bytes.Clone(data[p+recordHeader:end]))
		}
		p = end
	}
	return out
}

//NOTE: for parsing the records
//iff a valid record starts here, take it and jump past it.
// Otherwise move forward ONE byte and try again. That single-byte step is how
// we resynchronize after padding or a torn fragment: we don't know where the
// next good record starts, so we look everywhere. The magic check makes this
// fast (most positions fail on the first byte), and the CRC makes it safe
// (random bytes that happen to look like "GFSR" won't pass the checksum).
