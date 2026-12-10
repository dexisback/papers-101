package chunkserver

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type chunkMeta struct {
	version common.ChunkVersion
	length  int64
	sums    []uint32
	corrupt bool
}

// store is the whole on-disk collection. contains  dir = folder where everything lives and  chunkMeta
type store struct {
	dir       string
	blockSize int64
	mu        sync.RWMutex
	meta      map[common.ChunkHandle]*chunkMeta
}

// openStore runs once at startup and creats the directory "if needed".
func openStore(dir string, blockSize int64) (*store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &store{dir: dir, blockSize: blockSize, meta: make(map[common.ChunkHandle]*chunkMeta)}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".chunk")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			continue
		}
		h := common.ChunkHandle(n)
		raw, err := os.ReadFile(s.verPath(h))
		if err != nil {
			return nil, fmt.Errorf("chunk %d: %w", h, err)
		}
		v, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("chunk %d: bad version file: %w", h, err)
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		m := &chunkMeta{version: common.ChunkVersion(v), length: info.Size()}
		if m.sums, err = s.loadSums(h, m.length); err != nil {
			return nil, fmt.Errorf("chunk %d: %w", h, err)
		}

		s.meta[h] = m //build the store

	}
	return s, nil

}

func (s *store) chunkPath(h common.ChunkHandle) string {
	return filepath.Join(s.dir, fmt.Sprintf("%d.chunk", h))
}

func (s *store) verPath(h common.ChunkHandle) string {
	return filepath.Join(s.dir, fmt.Sprintf("%d.ver", h))
}

func (s *store) writeVersion(h common.ChunkHandle, v common.ChunkVersion) error {
	return os.WriteFile(s.verPath(h), []byte(strconv.FormatUint(uint64(v), 10)), 0o644)
}

// takes the write lock . if the chunk is alr in the meta, it returns nil and does nothing (idempotency -- the master can retry a create safely)
func (s *store) create(h common.ChunkHandle, v common.ChunkVersion) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.meta[h]; ok {
		return nil
	}
	if err := os.WriteFile(s.chunkPath(h), nil, 0o644); err != nil {
		return err
	}
	if err := s.writeVersion(h, v); err != nil {
		return err
	}

	if err := s.saveSums(h, nil); err != nil {
		return err
	}

	s.meta[h] = &chunkMeta{version: v}
	return nil
}

// has and version are read only lookups under the read lock.
// the write path uses version ultimately for stale and all
func (s *store) has(h common.ChunkHandle) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.meta[h]
	return ok
}

func (s *store) version(h common.ChunkHandle) (common.ChunkVersion, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.meta[h]
	if !ok {
		return 0, false
	}
	return m.version, true
}

func (s *store) setVersion(h common.ChunkHandle, v common.ChunkVersion) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meta[h]
	if !ok {
		return fmt.Errorf("chunk %d not found", h)
	}
	if err := s.writeVersion(h, v); err != nil {
		return err
	}
	m.version = v
	return nil
}

// read returns upto n bytes starting at off. reading at or past the end of the chunk will return you no data
func (s *store) read(h common.ChunkHandle, off, n int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meta[h]
	if !ok {
		return nil, fmt.Errorf("chunk %d not found", h)
	}
	if m.corrupt {
		return nil, fmt.Errorf("chunk %d is corrupt", h)
	}

	if off >= m.length {
		return nil, nil
	}
	n = min(n, m.length-off)

	f, err := os.Open(s.chunkPath(h))
	if err != nil {
		return nil, err
	}
	defer f.Close()

	buf, err := s.readVerified(h, m, f, off, n)
	if err != nil {
		return nil, err
	}
	return buf, nil

	// buf := make([]byte, n)
	// if _, err := f.ReadAt(buf, off); err != nil && err != io.EOF {
	// 	return nil, err
	// }
	// return buf, nil
}

// writeAt writes data at off, growing the chunk if need be. a gap before off reads back as zeroes
// NOTE: now computes the new checksums BEFORE touching the file
func (s *store) writeAt(h common.ChunkHandle, off int64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.meta[h]
	if !ok {
		return fmt.Errorf("chunk %d not found", h)
	}
	if m.corrupt {
		return fmt.Errorf("chunk %d is corrupt", h)
	}
	f, err := os.OpenFile(s.chunkPath(h), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	sums, err := s.sumsAfterWrite(h, m, f, off, data)
	if err != nil {
		return err
	}

	if _, err := f.WriteAt(data, off); err != nil {
		return err
	}
	m.length = max(m.length, off+int64(len(data)))
	m.sums = sums
	return s.saveSums(h, sums)
}

func (s *store) remove(h common.ChunkHandle) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.meta[h]; !ok {
		return nil
	}
	delete(s.meta, h)
	os.Remove(s.verPath(h))
	os.Remove(s.crcPath(h))
	return os.Remove(s.chunkPath(h))
}

// changed: corrupt chunks are left out, so the master stops counting this server as a holder of the item

func (s *store) list() []rpc.ChunkInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	infos := make([]rpc.ChunkInfo, 0, len(s.meta))
	for h, m := range s.meta {
		if m.corrupt {
			continue
		}
		infos = append(infos, rpc.ChunkInfo{Handle: h, Version: m.version, Length: m.length})
	}
	return infos
}

func (s *store) used() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var total int64
	for _, m := range s.meta {
		total += m.length
	}
	return total
}

func (s *store) length(h common.ChunkHandle) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.meta[h]
	if !ok {
		return 0, false
	}
	return m.length, true
}

//openstore sequence :
//Skip any file that doesn't end in .chunk. strings.CutSuffix strips the suffix and returns ok=false if it wasn't there.
//Parse the rest of the name as a number, which is the chunk handle. If it isn't a number, skip the file.
//Read the matching .ver file and parse the version.
//Read the chunk's length from the file size, using e.Info().
