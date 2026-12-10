package master

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

//a snapshot copies a file or whole directory tree completely, no matter how large, by copying ONLY metadata
//data is copied later, lazily

//flow:
//1: lock the namespace (write locks)
//2: take back every lease on the chunks being snapshotted
//3: log the snapshot, then copy the metadata

const maxSnapshotTries = 5

// handling the snapshot RPC:
func (m *Master) takeSnapshot(req *rpc.SnapshotReq) (*rpc.Empty, error) {
	if err := validPath(req.Src); err != nil {
		return nil, err
	}
	if err := validPath(req.Dst); err != nil {
		return nil, err
	}
	if req.Dst == req.Src || strings.HasPrefix(req.Dst, req.Src+"/") || strings.HasPrefix(req.Src, req.Dst+"/") {
		return nil, fmt.Errorf("snapshot %s -> %s: source and destination overlap", req.Src, req.Dst)
	}

	//step 1: namespace locks
	reads := append(ancestors(req.Src), ancestors(req.Dst)...)
	defer m.ns.lock(reads, []string{req.Src, req.Dst})()

	// Steps 2 and 3. A writer can still add a brand-new chunk to a source
	// file while we revoke leases (appends aren't namespace-locked). If the
	// chunk list changed by the time we commit, start over.
	for try := 0; try < maxSnapshotTries; try++ {
		m.mu.RLock()
		handles, err := m.snapshotChunks(req.Src, req.Dst)
		m.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		done, err := m.snapshotWithLeasesRevoked(req, handles)
		if err != nil || done {
			return nil, err
		}
	}
	return nil, errors.New("snapshot: source kept changing; try again")
}

// step 2 and 3 carry out:
func (m *Master) snapshotWithLeasesRevoked(req *rpc.SnapshotReq, handles []common.ChunkHandle) (bool, error) {
	// findLeaseHolder takes one grantMu at a time. Taking several here in
	// handle order (they're sorted) means two snapshots can't deadlock.
	m.mu.RLock()
	chunks := make([]*chunk, len(handles))
	for i, h := range handles {
		chunks[i] = m.chunks[h]
	}
	m.mu.RUnlock()
	for _, c := range chunks {
		c.grantMu.Lock()
		defer c.grantMu.Unlock()
	}

	// Step 2.
	m.revokeLeases(handles, chunks)

	// Step 3. Check nothing changed, then log + apply.
	m.mu.Lock()
	defer m.mu.Unlock()
	now, err := m.snapshotChunks(req.Src, req.Dst)
	if err != nil {
		return false, err
	}
	if !slices.Equal(now, handles) {
		return false, nil
	}
	return true, m.commit(logRecord{Op: opSnap, Path: req.Src, Dst: req.Dst})
}

// revoke lease takes back every live lease on the given chunks
func (m *Master) revokeLeases(handles []common.ChunkHandle, chunks []*chunk) {
	var wg sync.WaitGroup
	for i, c := range chunks {
		m.mu.Lock()
		if !c.hasLease() {
			m.mu.Unlock()
			continue
		}
		primary, expiry, h := c.primary, c.leaseExpiry, handles[i]
		c.primary, c.secondaries, c.leaseExpiry = "", nil, time.Time{}
		m.mu.Unlock()

		wg.Add(1)
		go func() {
			defer wg.Done()
			err := rpc.Call(string(primary), rpc.MethodRevokeLease, &rpc.RevokeLeaseReq{Handle: h}, nil)
			if err != nil {
				time.Sleep(time.Until(expiry))
			}
		}()
	}
	wg.Wait()
}

func (m *Master) copyOnWrite(path string, index int64, handle common.ChunkHandle) (common.ChunkHandle, error) {
	m.mu.RLock()
	c := m.chunks[handle]
	m.mu.RUnlock()

	c.grantMu.Lock() // same lock lease granting uses: no lease on C while we copy it
	defer c.grantMu.Unlock()

	m.mu.Lock()
	f, ok := m.files[path]
	if !ok || index >= int64(len(f.chunks)) {
		m.mu.Unlock()
		return 0, fmt.Errorf("%s changed during write", path)
	}
	if f.chunks[index] != handle || c.refs <= 1 {
		h := f.chunks[index] // already copied by someone else, or not shared
		m.mu.Unlock()
		return h, nil
	}
	// Reserve the new handle (same idea as allocateChunk).
	newHandle := m.nextHandle + 1
	if err := m.commit(logRecord{Op: opHandle, Handle: newHandle}); err != nil {
		m.mu.Unlock()
		return 0, err
	}
	m.pending[newHandle] = true
	replicas := m.liveReplicas(c)
	version := c.version
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.pending, newHandle)
		m.mu.Unlock()
	}()

	// Every server with a current copy of C makes C' from it, locally.
	var copied []common.ServerAddr
	for _, addr := range replicas {
		req := &rpc.SnapshotChunkReq{Old: handle, New: newHandle, Version: version}
		if err := rpc.Call(string(addr), rpc.MethodSnapshotChunk, req, nil); err == nil {
			copied = append(copied, addr)
		}
	}
	if len(copied) == 0 {
		return 0, fmt.Errorf("copy-on-write of chunk %d failed on every replica", handle)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.commit(logRecord{Op: opCOW, Path: path, Handle: handle, NewHandle: newHandle}); err != nil {
		return 0, err
	}
	nc := m.chunks[newHandle]
	for _, addr := range copied {
		nc.replicas[addr] = true
	}
	return newHandle, nil
}

// snapshotChunks returns the sorted, unique chunk handles of src (a file, or every file under src/).
// it fails if src has no files or dst already exists. caller holds m.mu.
func (m *Master) snapshotChunks(src, dst string) ([]common.ChunkHandle, error) {
	var handles []common.ChunkHandle
	found := false
	for p, f := range m.files {
		if p == dst || strings.HasPrefix(p, dst+"/") {
			return nil, fmt.Errorf("snapshot: %s already exists", dst)
		}
		if p == src || strings.HasPrefix(p, src+"/") {
			found = true
			handles = append(handles, f.chunks...)
		}
	}
	if !found {
		return nil, fmt.Errorf("snapshot: %s not found", src)
	}
	slices.Sort(handles)
	return slices.Compact(handles), nil
}

// recountRefs rebuilds every chunk's reference count from the files. used after loading a checkpoint, which doesnt store counts
func (m *Master) recountRefs() {
	for _, c := range m.chunks {
		c.refs = 0
	}
	for _, f := range m.files {
		for _, h := range f.chunks {
			if c, ok := m.chunks[h]; ok {
				c.refs++
			}
		}
	}
}
