// operation log + checkpoints
// master needs ts for persistence because its in memory
package master

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/dexisback/papers-101/gfs/internal/common"
)

const (
	opCreate  = "create"
	opDelete  = "delete"
	opHandle  = "handle"
	opChunk   = "chunk"
	opVersion = "version"
	opHide    = "hide"
	opForget  = "forget"
	opSnap    = "snapshot" // snapshot: copy file metadata Path -> Dst, chunks shared
	opCOW     = "cow"      // copy-on-write: Path now uses NewHandle in place of Handle
	opRename  = "rename"   // hidden file Path goes back to its old name Dst: undelete
	opSetRepl = "setrep"   // file Path should have Factor copies of each chunk
)

// one logRecord is one line of history.
// a record looks like {"Op": "create", "Path": "/a"}
type logRecord struct {
	Op        string
	Path      string              `json:",omitempty"`
	Handle    common.ChunkHandle  `json:",omitempty"`
	Version   common.ChunkVersion `json:",omitempty"`
	Time      int64               `json:",omitempty"`
	Dst       string              `json:",omitempty"` // opSnap destination
	NewHandle common.ChunkHandle  `json:",omitempty"` // opCOW copy
	Seq       uint64              `json:",omitempty"`
	Factor    int                 `json:",omitempty"` // replication level (opSetRepl)
}

//checkpoint data is the full persistenct state at a momment

type checkpointData struct {
	LogGen     uint64
	NextHandle common.ChunkHandle
	Files      map[string][]common.ChunkHandle
	Versions   map[common.ChunkHandle]common.ChunkVersion
	Seq        uint64
	// files with a non-default replication level (most files have none)
	Replication map[string]int `json:",omitempty"`
}

// how many records between automatic checkpoints
const defaultCheckpointEvery = 10000

type opLog struct {
	dir string
	gen uint64
	f   *os.File
}

func logPath(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("oplog.%06d", gen))
}

//6 is the minimum width, not maximum. earlier it would have been oplog.1 , oplog.10, etc. now it is -> oplog.000001, oplog.000002

func checkpointPath(dir string) string { return filepath.Join(dir, "checkpoint") }

func openLog(dir string, gen uint64) (*opLog, error) {
	f, err := os.OpenFile(logPath(dir, gen), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644) //O_APPEND : every write goes to the end . O_CREATE means we make it if missing
	if err != nil {
		return nil, err
	}
	return &opLog{dir: dir, gen: gen, f: f}, nil
}

// write one record and force it on the disk
func (l *opLog) append(r logRecord) error {
	payload, err := json.Marshal(r)
	if err != nil {
		return err
	}
	frame := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[8:], payload)

	if _, err := l.f.Write(frame); err != nil {
		return err
	}
	return l.f.Sync()
}

func (l *opLog) close() error { return l.f.Close() }

// return every intact record in one log file.
// if the file ends w a partial or corrupt record, it stops there
func readLog(path string) ([]logRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)

	var records []logRecord
	for {
		var header [8]byte
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if err != io.EOF {
				slog.Warn("oplog: torn record header, ignoring tail", "file", path)
			}
			return records, nil
		}
		n := binary.BigEndian.Uint32(header[0:4])
		sum := binary.BigEndian.Uint32(header[4:8])

		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil || crc32.ChecksumIEEE(payload) != sum {
			slog.Warn("oplog: torn or corrupt record, ignoring tail", "file", path)
			return records, nil
		}
		var rec logRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			return nil, fmt.Errorf("%s: bad record: %w", path, err)
		}
		records = append(records, rec)
	}
}

// return the generation numbers of all oplog files, oldest first
func listLogs(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var gens []uint64
	for _, e := range entries {
		s, ok := strings.CutPrefix(e.Name(), "oplog.")
		if !ok {
			continue
		}
		if g, err := strconv.ParseUint(s, 10, 64); err == nil {
			gens = append(gens, g)
		}
	}
	slices.Sort(gens)
	return gens, nil
}

func loadCheckpoint(dir string) (*checkpointData, error) {
	raw, err := os.ReadFile(checkpointPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil //no checkpoint yet
	}
	if err != nil {
		return nil, err
	}
	var cp checkpointData
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, fmt.Errorf("checkpoint: %w", err)
	}
	return &cp, nil
}

func writeCheckpoint(dir string, cp *checkpointData) error {
	raw, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	tmp := checkpointPath(dir) + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, checkpointPath(dir)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func removeLogsBefore(dir string, gen uint64) {
	gens, err := listLogs(dir)
	if err != nil {
		return
	}
	for _, g := range gens {
		if g < gen {
			os.Remove(logPath(dir, g))
		}
	}
}

//---------//

// related to master: commit/apply/recover/checkpoint
// NOTE: a commit is the only way persisteny metadata changes at runtime
//
//	func (m *Master) commit(r logRecord) error {
//		if err := m.log.append(r); err != nil {
//			return fmt.Errorf("oplog: %w", err)
//		}
//		m.apply(r)
//
//		m.sinceCheckpoint++
//		if m.sinceCheckpoint >= m.checkpointEvery && m.cpMu.TryLock() {
//			go func() {
//				defer m.cpMu.Unlock()
//				if err := m.checkpoint(); err != nil {
//					slog.Error("checkpoint failed", "err", err)
//				}
//			}()
//		}
//		return nil
//	}
func (m *Master) commit(r logRecord) error {
	r.Seq = m.seq + 1
	if err := m.persist(r); err != nil {
		return err
	}
	return m.shipLog(r)
}

func (m *Master) persist(r logRecord) error {
	if err := m.log.append(r); err != nil {
		return fmt.Errorf("oplog: %w", err)
	}
	m.apply(r)
	m.seq = r.Seq

	m.sinceCheckpoint++

	if m.sinceCheckpoint >= m.checkpointEvery && m.cpMu.TryLock() {
		go func() {
			defer m.cpMu.Unlock()
			if err := m.checkpoint(); err != nil {
				slog.Error("checkpoint failed", "err", err)
			}
		}()
	}
	return nil
}

// apply changes in memory state for one record , which is used by commit at runtime and by replay during recovery
func (m *Master) apply(r logRecord) {
	switch r.Op {
	case opCreate:
		m.files[r.Path] = &file{}
	case opDelete:
		if f, ok := m.files[r.Path]; ok {
			for _, h := range f.chunks {
				if c, ok := m.chunks[h]; ok {
					c.refs--
				}
			}
		}
		delete(m.files, r.Path)
	case opHandle:
		m.nextHandle = max(m.nextHandle, r.Handle)
	case opChunk:
		m.nextHandle = max(m.nextHandle, r.Handle)
		m.chunks[r.Handle] = newChunk(r.Version)
		if f, ok := m.files[r.Path]; ok {
			f.chunks = append(f.chunks, r.Handle)
			m.chunks[r.Handle].refs = 1
		}
	case opVersion:
		if c, ok := m.chunks[r.Handle]; ok {
			c.version = r.Version
		}

	case opHide:
		if f, ok := m.files[r.Path]; ok {
			delete(m.files, r.Path)
			m.files[hiddenName(r.Path, r.Time)] = f
		}
	case opForget:
		delete(m.chunks, r.Handle)
	case opSnap:
		for _, src := range m.snapshotSources(r.Path) {
			dst := r.Dst + strings.TrimPrefix(src, r.Path)
			chunks := slices.Clone(m.files[src].chunks)
			// the copy keeps the source's replication level
			m.files[dst] = &file{chunks: chunks, replication: m.files[src].replication}
			for _, h := range chunks {
				if c, ok := m.chunks[h]; ok {
					c.refs++
				}
			}
		}
	case opCOW:
		m.nextHandle = max(m.nextHandle, r.NewHandle)
		old, ok := m.chunks[r.Handle]
		f, fok := m.files[r.Path]
		if !ok || !fok {
			break
		}
		if i := slices.Index(f.chunks, r.Handle); i >= 0 {
			nc := newChunk(old.version)
			nc.refs = 1
			m.chunks[r.NewHandle] = nc
			f.chunks[i] = r.NewHandle
			old.refs--
		}
	case opRename:
		if f, ok := m.files[r.Path]; ok {
			delete(m.files, r.Path)
			m.files[r.Dst] = f
		}
	case opSetRepl:
		if f, ok := m.files[r.Path]; ok {
			f.replication = r.Factor
		}
	}
}

// say cheese
func (m *Master) snapshot(gen uint64) *checkpointData {
	cp := &checkpointData{
		LogGen:     gen,
		NextHandle: m.nextHandle,
		Files:      make(map[string][]common.ChunkHandle, len(m.files)),
		Versions:   make(map[common.ChunkHandle]common.ChunkVersion, len(m.chunks)),
		Seq:        m.seq,
	}
	for p, f := range m.files {
		cp.Files[p] = slices.Clone(f.chunks) // copy: the live slice keeps changing
		if f.replication != 0 {
			if cp.Replication == nil {
				cp.Replication = make(map[string]int)
			}
			cp.Replication[p] = f.replication
		}
	}
	for h, c := range m.chunks {
		cp.Versions[h] = c.version
	}
	return cp
}

// Checkpoint forces a checkpoint now (tests use it); one at a time, like the automatic ones.
func (m *Master) Checkpoint() error {
	m.cpMu.Lock()
	defer m.cpMu.Unlock()
	return m.checkpoint()
}

// switch to a new log file after a checkpoint:
func (m *Master) checkpoint() error {
	m.mu.Lock()
	gen := m.log.gen + 1
	next, err := openLog(m.dir, gen)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	old := m.log
	m.log = next
	cp := m.snapshot(gen)
	m.sinceCheckpoint = 0
	m.mu.Unlock()
	old.close()

	if err := writeCheckpoint(m.dir, cp); err != nil {
		return err
	}
	removeLogsBefore(m.dir, gen)
	slog.Info("checkpoint written", "log_gen", gen, "files", len(cp.Files), "chunks", len(cp.Versions))
	return nil
}

func (m *Master) loadState(cp *checkpointData) {
	m.files = make(map[string]*file, len(cp.Files))
	m.chunks = make(map[common.ChunkHandle]*chunk, len(cp.Versions))
	m.nextHandle = cp.NextHandle
	m.seq = cp.Seq
	for h, v := range cp.Versions {
		m.chunks[h] = newChunk(v)
	}
	for p, hs := range cp.Files {
		m.files[p] = &file{chunks: hs, replication: cp.Replication[p]}
	}
	m.recountRefs() // refs aren't in the checkpoint, we derive them from the files
}

// recover rebuilds state from disk at startup
func (m *Master) recover() (bool, error) {
	if err := os.MkdirAll(m.dir, 0o755); err != nil {
		return false, err
	}
	cp, err := loadCheckpoint(m.dir)
	if err != nil {
		return false, err
	}
	gens, err := listLogs(m.dir)
	if err != nil {
		return false, err
	}

	// 1. Start from the checkpoint, if there is one.
	var from uint64
	found := false
	if cp != nil {
		found = true
		from = cp.LogGen
		m.loadState(cp) //we moved the loading code into laodingState because shadow uses loadState asw
	}

	// 2. Replay every log generation the checkpoint doesn't cover, oldest first.
	replayed := 0
	for _, g := range gens {
		if g < from {
			continue
		}
		records, err := readLog(logPath(m.dir, g))
		if err != nil {
			return false, err
		}
		for _, r := range records {
			m.apply(r)
			m.seq = max(m.seq, r.Seq)
		}
		replayed += len(records)
	}
	found = found || replayed > 0

	// 3. Fold everything into a new checkpoint and start a clean log after it.
	// This also throws away any torn tail we skipped above.
	gen := from
	if len(gens) > 0 {
		gen = max(gen, gens[len(gens)-1])
	}
	gen++
	m.log, err = openLog(m.dir, gen)
	if err != nil {
		return false, err
	}
	if err := writeCheckpoint(m.dir, m.snapshot(gen)); err != nil {
		return false, err
	}
	removeLogsBefore(m.dir, gen)

	slog.Info("master recovered", "files", len(m.files), "chunks", len(m.chunks), "replayed", replayed)
	return found, nil
}
