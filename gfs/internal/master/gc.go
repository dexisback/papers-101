package master

// Garbage collection.
//
// GFS never frees storage the moment you delete a file. Instead:
//
//  1. Delete just RENAMES the file to a hidden name that includes the
//     deletion time:  /logs/a  ->  /.deleted/1733750000000000000/logs/a
//     It's logged like any other change, still readable under the hidden
//     name, and can be renamed back with undelete (end of this file).
//  2. A regular background scan removes hidden files older than
//     GCRetention (3 days in production) from the namespace for good.
//  3. The same scan finds ORPHAN chunks: chunks that no file points to any
//     more. The master forgets them.
//  4. Chunkservers learn about it through heartbeats: when a server reports
//     a chunk the master doesn't know, the reply says "delete it" (heartbeat.go).
//
// Why so lazy? It's simple and reliable. A chunkserver that was down when a
// file was deleted, or a chunk whose creation half-failed, gets cleaned up
// the same way, with no special-case messages that might get lost. The cost
// is that space comes back late, which is fine for GFS's workloads.

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const hiddenPrefix = "/.deleted/"

// hiddenName builds the name a deleted file is kept under.
func hiddenName(path string, deletedAt int64) string {
	return fmt.Sprintf("%s%d%s", hiddenPrefix, deletedAt, path)
}

// parseHidden returns the deletion time from a hidden name, or false if the
// path is not a hidden name.
func parseHidden(name string) (time.Time, bool) {
	rest, ok := strings.CutPrefix(name, hiddenPrefix)
	if !ok {
		return time.Time{}, false
	}
	stamp, _, ok := strings.Cut(rest, "/")
	if !ok {
		return time.Time{}, false
	}
	nanos, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, nanos), true
}

// hiddenOriginal returns the path a hidden file had before it was deleted:
// "/.deleted/1733.../logs/a" -> "/logs/a".
func hiddenOriginal(name string) (string, bool) {
	rest, ok := strings.CutPrefix(name, hiddenPrefix)
	if !ok {
		return "", false
	}
	_, path, ok := strings.Cut(rest, "/")
	if !ok || path == "" {
		return "", false
	}
	return "/" + path, true
}

// collectGarbage is steps 2 and 3. Caller holds m.mu (write lock).
func (m *Master) collectGarbage() {
	// Step 2: hidden files past their retention leave the namespace.
	for name := range m.files {
		deletedAt, hidden := parseHidden(name)
		if !hidden || time.Since(deletedAt) < m.cfg.GCRetention {
			continue
		}
		if err := m.commit(logRecord{Op: opDelete, Path: name}); err != nil {
			slog.Error("gc: removing hidden file", "file", name, "err", err)
			return
		}
		slog.Info("gc: deleted file for good", "file", name)
	}

	// Step 3: any chunk no file references is an orphan. "pending" chunks
	// are being created right now and aren't attached to their file yet.
	referenced := make(map[common.ChunkHandle]bool)
	for _, f := range m.files {
		for _, h := range f.chunks {
			referenced[h] = true
		}
	}
	for h := range m.chunks {
		if referenced[h] || m.pending[h] {
			continue
		}
		if err := m.commit(logRecord{Op: opForget, Handle: h}); err != nil {
			slog.Error("gc: forgetting orphan chunk", "chunk", h, "err", err)
			return
		}
		slog.Info("gc: orphan chunk forgotten", "chunk", h)
	}
	// Step 4 happens in heartbeat.go: the next report from any server still
	// holding one of these chunks gets "delete it" back.
}

// undelete renames a hidden file back to its old name, as long as GC hasn't
// removed it yet and nothing else has taken the name meanwhile.
func (m *Master) undelete(req *rpc.UndeleteReq) (*rpc.Empty, error) {
	original, ok := hiddenOriginal(req.Path)
	if !ok {
		return nil, fmt.Errorf("%s is not a deleted file (see: ls %s)", req.Path, hiddenPrefix)
	}
	// Like any rename: read-lock both parent chains, write-lock both names.
	reads := append(ancestors(req.Path), ancestors(original)...)
	defer m.ns.lock(reads, []string{req.Path, original})()

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.files[req.Path]; !ok {
		return nil, fmt.Errorf("%s not found (already garbage collected?)", req.Path)
	}
	if _, taken := m.files[original]; taken {
		return nil, fmt.Errorf("%s exists again; can't undelete over it", original)
	}
	return nil, m.commit(logRecord{Op: opRename, Path: req.Path, Dst: original})
}
