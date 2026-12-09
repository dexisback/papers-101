package chunkserver

import (
	"bytes"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const testBlock = 64 * 1024

// flipByte damages one byte of a chunk file on disk, like a failing sector.
func flipByte(t *testing.T, s *store, h common.ChunkHandle, at int64) {
	t.Helper()
	f, err := os.OpenFile(s.chunkPath(h), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, 1)
	f.ReadAt(b, at)
	b[0] ^= 0xFF
	f.WriteAt(b, at)
}

func newStore(t *testing.T) *store {
	t.Helper()
	s, err := openStore(t.TempDir(), testBlock)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestChecksumsCatchCorruption(t *testing.T) {
	s := newStore(t)
	s.create(1, 1)
	data := bytes.Repeat([]byte("0123456789"), 20000) // 200 KB, 4 blocks
	if err := s.writeAt(1, 0, data); err != nil {
		t.Fatal(err)
	}
	if got, err := s.read(1, 0, int64(len(data))); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("clean read failed: %v", err)
	}

	flipByte(t, s, 1, 150*1024) // inside block 2
	if _, err := s.read(1, 0, 10); err != nil {
		t.Fatal("block 0 is fine; reading only it must still work before corruption is found")
	}
	if _, err := s.read(1, 140*1024, 20*1024); err == nil {
		t.Fatal("reading block 2 must fail")
	}
	// From now on the whole chunk is refused and hidden from the master.
	if _, err := s.read(1, 0, 10); err == nil {
		t.Fatal("a chunk known to be corrupt must not be served at all")
	}
	if len(s.list()) != 0 || !slices.Equal(s.corrupted(), []common.ChunkHandle{1}) {
		t.Fatal("corrupt chunk should be reported as corrupt, not as held")
	}
}

// Rule 2: a write that only partly covers a damaged block must not paper over it.
func TestPartialOverwriteVerifiesOldBytes(t *testing.T) {
	s := newStore(t)
	s.create(1, 1)
	s.writeAt(1, 0, make([]byte, 100*1024))
	flipByte(t, s, 1, 10)
	if err := s.writeAt(1, 50, []byte("hi")); err == nil {
		t.Fatal("write into a corrupt block must fail, not recompute a 'valid' checksum")
	}
}

// Appends, gap writes and overwrites all keep checksums correct.
func TestChecksumsStayCorrectAcrossWrites(t *testing.T) {
	s := newStore(t)
	s.create(1, 1)
	want := []byte{}
	write := func(off int, data []byte) {
		t.Helper()
		if err := s.writeAt(1, int64(off), data); err != nil {
			t.Fatal(err)
		}
		if need := off + len(data); need > len(want) {
			want = append(want, make([]byte, need-len(want))...)
		}
		copy(want[off:], data)
	}
	write(0, bytes.Repeat([]byte{'a'}, 1000))          // small append
	write(1000, bytes.Repeat([]byte{'b'}, 70*1024))    // append crossing a block edge
	write(200*1024, []byte("after a gap"))             // gap: zeros in between
	write(60*1024, bytes.Repeat([]byte{'c'}, 10*1024)) // overwrite across a block edge

	got, err := s.read(1, 0, 1<<20)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read back mismatch: %v", err)
	}
	if err := s.verifyAll(1); err != nil {
		t.Fatalf("checksums are wrong after writes: %v", err)
	}
}

func TestChecksumsSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s, _ := openStore(dir, testBlock)
	s.create(1, 1)
	s.writeAt(1, 0, bytes.Repeat([]byte{'x'}, 100*1024))
	flipByte(t, s, 1, 5)

	s2, err := openStore(dir, testBlock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s2.read(1, 0, 10); err == nil {
		t.Fatal("checksums loaded from disk must still catch the damage")
	}
}

// Rule 3: corruption in a chunk nobody reads is found by the scrubber and
// reported in the heartbeat.
func TestScrubberFindsIdleCorruption(t *testing.T) {
	fm := startFakeMaster(t)
	cs := startChunkServer(t, fm, t.TempDir())
	rpc.Call(string(cs.Addr()), rpc.MethodCreateChunk, &rpc.CreateChunkReq{Handle: 4, Version: 1}, nil)
	cs.store.writeAt(4, 0, bytes.Repeat([]byte{'z'}, 10*1024))
	flipByte(t, cs.store, 4, 100)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fm.mu.Lock()
		corrupt := fm.last.Corrupt
		fm.mu.Unlock()
		if slices.Contains(corrupt, 4) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("scrubber never reported the corrupt chunk")
}
