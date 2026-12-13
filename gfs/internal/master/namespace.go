//covers create/delete/list and fiel info. each handler locks the mutex, touches the `files` maps and returns .
//a handler that returns nil, nil sends an empty reply

package master

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type file struct {
	chunks      []common.ChunkHandle
	replication int // copies wanted per chunk; 0 means Config.ReplicationFactor
}

// slop handler: (/s)
func validPath(p string) error {
	if !strings.HasPrefix(p, "/") || len(p) < 2 || strings.HasSuffix(p, "/") {
		return fmt.Errorf("invalid path %q", p)
	}

	if strings.HasPrefix(p, hiddenPrefix) {
		return fmt.Errorf("%s is reserved for deleted files", hiddenPrefix)
	}

	return nil
}

// namespace locking:
type nsLock struct {
	rw   sync.RWMutex
	refs int // how many operations hold or wait for it; 0 -> delete it
}

type nsLocks struct {
	mu    sync.Mutex
	locks map[string]*nsLock
}

func newNSLocks() *nsLocks { return &nsLocks{locks: make(map[string]*nsLock)} }

// ancestors("/a/b/c") = ["/a", "/a/b"].
func ancestors(path string) []string {
	var out []string
	for i := 1; i < len(path); i++ {
		if path[i] == '/' {
			out = append(out, path[:i])
		}
	}
	return out
}

func (n *nsLocks) lock(reads, writes []string) (unlock func()) {
	mode := make(map[string]bool) // path -> true means write
	for _, p := range reads {
		mode[p] = mode[p] || false
	}
	for _, p := range writes {
		mode[p] = true
	}
	paths := make([]string, 0, len(mode))
	for p := range mode {
		paths = append(paths, p)
	}
	sort.Slice(paths, func(i, j int) bool {
		di, dj := strings.Count(paths[i], "/"), strings.Count(paths[j], "/")
		if di != dj {
			return di < dj
		}
		return paths[i] < paths[j]
	})

	// Locks are created on first use and deleted when nobody needs them, so
	// the table only ever holds paths that are busy right now.
	held := make([]*nsLock, len(paths))
	for i, p := range paths {
		n.mu.Lock()
		l, ok := n.locks[p]
		if !ok {
			l = &nsLock{}
			n.locks[p] = l
		}
		l.refs++
		n.mu.Unlock()

		if mode[p] {
			l.rw.Lock()
		} else {
			l.rw.RLock()
		}
		held[i] = l
	}

	return func() {
		for i := len(paths) - 1; i >= 0; i-- {
			if mode[paths[i]] {
				held[i].rw.Unlock()
			} else {
				held[i].rw.RUnlock()
			}
			n.mu.Lock()
			held[i].refs--
			if held[i].refs == 0 {
				delete(n.locks, paths[i])
			}
			n.mu.Unlock()
		}
	}
}

func (n *nsLocks) lockForChange(path string) func() {
	return n.lock(ancestors(path), []string{path})
}

func (m *Master) createFile(req *rpc.CreateFileReq) (*rpc.Empty, error) {
	if err := validPath(req.Path); err != nil {
		return nil, err
	}
	defer m.ns.lockForChange(req.Path)() // lock now, unlock on return
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.files[req.Path]; ok {
		return nil, fmt.Errorf("%s already exists", req.Path)
	}
	return nil, m.commit(logRecord{Op: opCreate, Path: req.Path})

	// m.files[req.Path] = &file{}
	// return nil, nil
}

func (m *Master) deleteFile(req *rpc.DeleteFileReq) (*rpc.Empty, error) {
	defer m.ns.lockForChange(req.Path)()
	m.mu.Lock()
	defer m.mu.Unlock()
	// if _, ok := m.files[req.Path]; !ok {
	// 	return nil, fmt.Errorf("%s not found", req.Path)
	// }
	if _, ok := m.files[req.Path]; !ok || strings.HasPrefix(req.Path, hiddenPrefix) {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	return nil, m.commit(logRecord{Op: opHide, Path: req.Path, Time: time.Now().UnixNano()})
	// return nil, m.commit(logRecord{Op: opDelete, Path: req.Path})

	// delete(m.files, req.Path)
	// return nil, nil
}

func (m *Master) listFiles(req *rpc.ListFilesReq) (*rpc.ListFilesResp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	showHidden := strings.HasPrefix(req.Prefix, hiddenPrefix)
	var paths []string
	for p := range m.files {
		if !strings.HasPrefix(p, req.Prefix) {
			continue
		}
		if strings.HasPrefix(p, hiddenPrefix) && !showHidden {
			continue
		}
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return &rpc.ListFilesResp{Paths: paths}, nil
}

func (m *Master) getFileInfo(req *rpc.GetFileInfoReq) (*rpc.GetFileInfoResp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	f, ok := m.files[req.Path]
	if !ok {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	return &rpc.GetFileInfoResp{NumChunks: int64(len(f.chunks))}, nil
}

// --
// snapshot sources lists the files of a snapshot of src copies
func (m *Master) snapshotSources(src string) []string {
	var out []string
	for p := range m.files {
		if strings.HasPrefix(p, hiddenPrefix) {
			continue
		}
		if p == src || strings.HasPrefix(p, src+"/") {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}
