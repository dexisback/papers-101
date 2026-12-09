//this handles the checksum system .
// every 64Kb piece of chunk gets its own checksum, saved in a .crc file next to the chunk itself. basically a fingerprint for the file
// on reads: before handing out any byte, verify if checksum mathces and only then pass to the client
// on writes: first chceck whether the incoming files are bwoken or corrupt, if not, stamp our fingerprint on top of it
//scrubber: timely run loop which checks files which are not being read by anyone, so no file is left corrupt in system even tho they arent being read

package chunkserver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
)

func (s *store) crcPath(h common.ChunkHandle) string {
	return filepath.Join(s.dir, fmt.Sprintf("%d.crc", h))
}

func (s *store) numBlocks(length int64) int64 {
	return (length + s.blockSize - 1) / s.blockSize
}

func (s *store) saveSums(h common.ChunkHandle, sums []uint32) error {
	buf := make([]byte, 4*len(sums))
	for i, sum := range sums {
		binary.BigEndian.PutUint32(buf[4*i:], sum)
	}
	return os.WriteFile(s.crcPath(h), buf, 0o644)
}

func (s *store) loadSums(h common.ChunkHandle, length int64) ([]uint32, error) {
	raw, err := os.ReadFile(s.crcPath(h))
	if errors.Is(err, os.ErrNotExist) {
		return s.computeSums(h, length)
	}
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != 4*s.numBlocks(length) {
		return nil, fmt.Errorf("checksum file has %d entries, chunk needs %d", len(raw)/4, s.numBlocks(length))
	}
	sums := make([]uint32, len(raw)/4)
	for i := range sums {
		sums[i] = binary.BigEndian.Uint32(raw[4*i:])
	}
	return sums, nil
}

func (s *store) computeSums(h common.ChunkHandle, length int64) ([]uint32, error) {
	data, err := os.ReadFile(s.chunkPath(h))
	if err != nil {
		return nil, err
	}
	data = data[:min(int64(len(data)), length)]
	sums := make([]uint32, s.numBlocks(length))
	for b := range sums {
		start := int64(b) * s.blockSize
		sums[b] = crc32.ChecksumIEEE(data[start:min(start+s.blockSize, length)])
	}
	if err := s.saveSums(h, sums); err != nil {
		return nil, err
	}
	return sums, nil
}
func (s *store) readBlock(f *os.File, m *chunkMeta, b int64) ([]byte, error) {
	start := b * s.blockSize
	buf := make([]byte, min(s.blockSize, m.length-start))
	if _, err := f.ReadAt(buf, start); err != nil && err != io.EOF {
		return nil, err
	}
	return buf, nil
}

func (s *store) checkBlock(h common.ChunkHandle, m *chunkMeta, b int64, block []byte) error {
	if crc32.ChecksumIEEE(block) == m.sums[b] {
		return nil
	}
	m.corrupt = true
	slog.Error("checksum mismatch: chunk is corrupt", "chunk", h, "block", b)
	return fmt.Errorf("chunk %d: checksum mismatch in block %d", h, b)
}
func (s *store) readVerified(h common.ChunkHandle, m *chunkMeta, f *os.File, off, n int64) ([]byte, error) {
	first, last := off/s.blockSize, (off+n-1)/s.blockSize
	out := make([]byte, 0, n)
	for b := first; b <= last; b++ {
		block, err := s.readBlock(f, m, b)
		if err != nil {
			return nil, err
		}
		if err := s.checkBlock(h, m, b, block); err != nil {
			return nil, err
		}
		// Keep only the part of this block inside [off, off+n).
		start := b * s.blockSize
		lo := max(off, start) - start
		hi := min(off+n, start+int64(len(block))) - start
		out = append(out, block[lo:hi]...)
	}
	return out, nil
}

func (s *store) sumsAfterWrite(h common.ChunkHandle, m *chunkMeta, f *os.File, off int64, data []byte) ([]uint32, error) {
	end := off + int64(len(data))
	newLen := max(m.length, end)
	sums := make([]uint32, s.numBlocks(newLen))
	copy(sums, m.sums) // untouched blocks keep their checksums

	if len(data) == 0 {
		return sums, nil
	}
	// If the write starts past the current end, the gap becomes zeros, which
	// changes the old last block too. So recompute from there.
	firstChanged := off / s.blockSize
	if off > m.length {
		firstChanged = m.length / s.blockSize
	}
	lastChanged := (end - 1) / s.blockSize

	for b := firstChanged; b <= lastChanged; b++ {
		start := b * s.blockSize
		block := make([]byte, min(s.blockSize, newLen-start)) // starts as zeros

		// Old bytes that survive in this block: verify, then copy them in.
		fullyCovered := off <= start && end >= start+int64(len(block))
		if start < m.length && !fullyCovered {
			old, err := s.readBlock(f, m, b)
			if err != nil {
				return nil, err
			}
			if err := s.checkBlock(h, m, b, old); err != nil {
				return nil, err
			}
			copy(block, old)
		}
		// New bytes that land in this block go on top.
		if lo, hi := max(off, start), min(end, start+int64(len(block))); lo < hi {
			copy(block[lo-start:hi-start], data[lo-off:hi-off])
		}
		sums[b] = crc32.ChecksumIEEE(block)
	}
	return sums, nil
}

func (s *store) verifyAll(h common.ChunkHandle) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meta[h]
	if !ok || m.corrupt || m.length == 0 {
		return nil
	}
	f, err := os.Open(s.chunkPath(h))
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = s.readVerified(h, m, f, 0, m.length)
	return err
}

func (s *store) corrupted() []common.ChunkHandle {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var hs []common.ChunkHandle
	for h, m := range s.meta {
		if m.corrupt {
			hs = append(hs, h)
		}
	}
	return hs
}
func (s *store) handles() []common.ChunkHandle {
	s.mu.RLock()
	defer s.mu.RUnlock()
	hs := make([]common.ChunkHandle, 0, len(s.meta))
	for h := range s.meta {
		hs = append(hs, h)
	}
	return hs
}

func (cs *ChunkServer) scrubLoop() {
	ticker := time.NewTicker(cs.cfg.ScrubInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for _, h := range cs.store.handles() {
				if err := cs.store.verifyAll(h); err != nil {
					slog.Warn("scrub found a bad chunk", "server", cs.Addr(), "chunk", h, "err", err)
				}
			}
		case <-cs.done:
			return
		}
	}
}

//crcPath builds the path of a chunk's checksums . example: 7.crc to 7.chunk
//numBlocks says how many 64KB pieces a chunk of a given length has. example: 100kb means 2 pieces
//saveSums writes the list of fingerprints to the .crc file, 4 bytes each
//loadSums runs at startup and reads a chunk's fingerprints back from its .crc file. if theres no file, it calls computeSums instead
//computeSums reads the whole chunk, computes a fingerprint for every piece and saves them . this is only used when no .crc exists
//readBlock reads one piece's bytes against its saved fingerprints. on a mismatch it marks the chunk corrupt and returns an error
//checkBlock compares one piece's bytes against its saved fingerprint. On a mismatch it marks the chunks corrupt and returns an error
//readVerified serves a read safely. It reads every whole piece the requested range touches -> checks each one -> then returns only the bytes that were asked for
//sumsAfterWrite runs before a write lands. it works out the new fingerprint list
//verifyAll checks every piece of one chunk . its the scrubbers unit of work
//corrupted lists the chunks marked corrupt, so the heartbeat can report them
//handles lists every chunk this server holds so that the scrubber knows what to walk through
//scrubLoop is a bg loop. keeps running
