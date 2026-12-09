package master

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
)

//GFS never frees storage the moment you delete a file. instead, it marks the file as deleted and waits for a garbage collection cycle to free the storage.
//default is 3 days for gc as per the paper

//flow: 1: rename the file to a hidden name that includes the deletion timestamp
//2: regular bg scanner loop keeps scanning and removing wtv is older than (here) 3 days
//3: namescan finds orphan chunks: chunks that no file points to anymore. the master forgets them
//4: chunkservers learn about it through heartbeats (how? when a server reports a chunk the master doesnt know, the reply says "delete it")

const hiddenPrefix = "/.deleted/"

// bulids the name a deleted file is kept under:
func hiddenName(path string, deletedAt int64) string {
	return fmt.Sprintf("%s%d%s", hiddenPrefix, deletedAt, path)
}

// return the deletion time from a hidden name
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
