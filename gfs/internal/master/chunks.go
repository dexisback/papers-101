package master

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const initialVersion common.ChunkVersion = 1

type chunk struct {
	version  common.ChunkVersion
	replicas map[common.ServerAddr]bool

	primary     common.ServerAddr
	secondaries []common.ServerAddr
	leaseExpiry time.Time
	grantMu     sync.Mutex //serialises lease grants for this chunk

	cloning map[common.ServerAddr]time.Time
	refs    int // files pointing at this chunk; >1 means shared by a snapshot
}

func (c *chunk) hasLease() bool {
	return c.primary != "" && time.Now().Before(c.leaseExpiry)
}

func (m *Master) getChunkLocations(req *rpc.GetChunkLocationsReq) (*rpc.GetChunkLocationsResp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	f, ok := m.files[req.Path]
	if !ok {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	if req.ChunkIndex < 0 || req.ChunkIndex >= int64(len(f.chunks)) {
		return nil, fmt.Errorf("%s has no chunk %d", req.Path, req.ChunkIndex)
	}
	handle := f.chunks[req.ChunkIndex]
	c := m.chunks[handle]

	replicas := m.liveReplicas(c)
	if len(replicas) == 0 {
		return nil, fmt.Errorf("chunk %d has no live replicas", handle)
	}
	return &rpc.GetChunkLocationsResp{Handle: handle, Version: c.version, Replicas: replicas}, nil
}

// allocateChunk appends a new chunk to the file at the given index and creates it on a set of chunkservers.
// note: if another caller alr did it, it returns their
func (m *Master) allocateChunk(path string, index int64) (common.ChunkHandle, error) {
	m.mu.Lock()
	f, ok := m.files[path]
	if !ok {
		m.mu.Unlock()
		return 0, fmt.Errorf("%s not found", path)
	}
	if index < int64(len(f.chunks)) {
		h := f.chunks[index]
		m.mu.Unlock()
		return h, nil
	}
	if index > int64(len(f.chunks)) {
		m.mu.Unlock()
		return 0, fmt.Errorf("%s has %d chunks, cannot allocate index %d", path, len(f.chunks), index)
	}
	targets := m.pickServers(m.cfg.ReplicationFactor, nil)
	handle := m.nextHandle + 1
	if err := m.commit(logRecord{Op: opHandle, Handle: handle}); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	// handle := m.nextHandle
	m.mu.Unlock()

	if len(targets) == 0 {
		return 0, errors.New("no live chunkservers")
	}

	created := make(map[common.ServerAddr]bool)
	for _, addr := range targets {
		req := &rpc.CreateChunkReq{Handle: handle, Version: initialVersion}
		if err := rpc.Call(string(addr), rpc.MethodCreateChunk, req, nil); err == nil {
			created[addr] = true
		}
	}
	if len(created) == 0 {
		return 0, errors.New("could not create chunk on any chunkserver")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if index < int64(len(f.chunks)) {
		return f.chunks[index], nil
	}
	if m.files[path] != f {
		return 0, fmt.Errorf("%s was deleted during chunk allocation", path)
	}
	rec := logRecord{Op: opChunk, Path: path, Handle: handle, Version: initialVersion}
	if err := m.commit(rec); err != nil {
		return 0, err
	}
	m.chunks[handle].replicas = created
	// CHANGED (end)
	return handle, nil
	// m.chunks[handle] = &chunk{version: initialVersion, replicas: created}
	// f.chunks = append(f.chunks, handle)
	// return handle, nil
}

// update: added pickserver to replicas.go

// // pickServer returns up to n live chunkservers. and the emptiest server being the first one.
// func (m *Master) pickServers(n int) []common.ServerAddr {
// 	live := m.liveServers()
// 	sort.Slice(live, func(i, j int) bool { return live[i].freeBytes > live[j].freeBytes })
// 	if len(live) > n {
// 		live = live[:n]
// 	}
// 	addrs := make([]common.ServerAddr, len(live))
// 	for i, s := range live {
// 		addrs[i] = s.addr
// 	}
// 	return addrs
// }

func newChunk(v common.ChunkVersion) *chunk {
	return &chunk{
		version:  v,
		replicas: make(map[common.ServerAddr]bool),
		cloning:  make(map[common.ServerAddr]time.Time),
	}
}
