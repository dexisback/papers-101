package chunkserver

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const pushTTL = time.Minute

type pushedData struct {
	data []byte
	at   time.Time
}

type pushBuffer struct {
	mu    sync.Mutex
	items map[string]pushedData
}

func newPushBuffer() *pushBuffer {
	return &pushBuffer{
		items: make(map[string]pushedData),
	}
}

func (b *pushBuffer) put(id string, data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.items[id] = pushedData{data: data, at: time.Now()}
}

func (b *pushBuffer) get(id string) ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.items[id]
	return p.data, ok
}

func (b *pushBuffer) drop(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.items, id)
}

func (b *pushBuffer) expire() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, p := range b.items {
		if time.Since(p.at) > pushTTL {
			delete(b.items, id)
		}
	}
}

// lease is the primary's state for one chunk
type lease struct {
	mu           sync.Mutex
	secondaries  []common.ServerAddr
	serial       uint64
	expiry       time.Time
	lastMutation time.Time
	revoked      bool // set by revokeLease under mu; no mutation may run after it
}

// grantLease goes to the primary. checks version older toh nahi than the server, if older stale. if not, saves the new version to disk, and creates the in-memory lease
func (cs *ChunkServer) grantLease(req *rpc.GrantLeaseReq) (*rpc.Empty, error) {
	cur, ok := cs.store.version(req.Handle)
	if !ok {
		return nil, fmt.Errorf("chunk %d not found", req.Handle)
	}
	if req.Version < cur {
		return nil, fmt.Errorf("chunk %d: lease for version %d, have %d", req.Handle, req.Version, cur)
	}
	if err := cs.store.setVersion(req.Handle, req.Version); err != nil {
		return nil, err
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.leases[req.Handle] = &lease{
		secondaries: req.Secondaries,
		expiry:      time.Now().Add(req.Duration),
	}
	return nil, nil
}

func (cs *ChunkServer) updateVersion(req *rpc.UpdateVersionReq) (*rpc.Empty, error) {
	cur, ok := cs.store.version(req.Handle)
	if !ok {
		return nil, fmt.Errorf("chunk %d not found", req.Handle)
	}
	if req.Version < cur {
		return nil, fmt.Errorf("chunk %d: version %d is older than %d", req.Handle, req.Version, cur)
	}
	if err := cs.store.setVersion(req.Handle, req.Version); err != nil {
		return nil, err
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	delete(cs.leases, req.Handle)
	cs.applied[req.Handle] = 0
	return nil, nil
}

// revokeLease is the master taking a lease back early, before a snapshot (paper 3.4).
// taking l.mu waits for any running mutation to finish; marking it revoked makes every
// later one fail, so the client goes back to the master (which will copy-on-write first).
func (cs *ChunkServer) revokeLease(req *rpc.RevokeLeaseReq) (*rpc.Empty, error) {
	cs.mu.Lock()
	l, ok := cs.leases[req.Handle]
	delete(cs.leases, req.Handle)
	cs.mu.Unlock()
	if ok {
		l.mu.Lock()
		l.revoked = true
		l.mu.Unlock()
	}
	return nil, nil
}

func (cs *ChunkServer) activeLease(h common.ChunkHandle) (*lease, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	l, ok := cs.leases[h]
	if !ok || !time.Now().Before(l.expiry) {
		return nil, fmt.Errorf("not primary for chunk %d", h)
	}
	l.lastMutation = time.Now()
	return l, nil
}

func (cs *ChunkServer) leasesToExtend() []common.ChunkHandle {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	now := time.Now()
	var handles []common.ChunkHandle
	for h, l := range cs.leases {
		if now.Before(l.expiry) && now.Sub(l.lastMutation) < cs.cfg.LeaseDuration {
			handles = append(handles, h)
		}
	}
	return handles
}

func (cs *ChunkServer) extendLease(h common.ChunkHandle, d time.Duration) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if l, ok := cs.leases[h]; ok {
		l.expiry = time.Now().Add(d)
	}
}

// pushData stores the bytes and passes them to the next server in the chain.
func (cs *ChunkServer) pushData(req *rpc.PushDataReq) (*rpc.Empty, error) {
	cs.pushed.put(req.DataID, req.Data)
	if len(req.Forward) == 0 {
		return nil, nil
	}
	next := &rpc.PushDataReq{DataID: req.DataID, Data: req.Data, Forward: req.Forward[1:]}
	return nil, rpc.Call(string(req.Forward[0]), rpc.MethodPushData, next, nil)
}

// writechunk runs on the primary: order the write -> apply it locally  -> then tell every secondary to apply it at the same offset
func (cs *ChunkServer) writeChunk(req *rpc.WriteChunkReq) (*rpc.Empty, error) {
	data, ok := cs.pushed.get(req.DataID)
	if !ok {
		return nil, fmt.Errorf("no pushed data for %q", req.DataID)
	}
	if req.Offset < 0 || req.Offset+int64(len(data)) > cs.cfg.ChunkSize {
		return nil, fmt.Errorf("write %d+%d does not fit in a chunk", req.Offset, len(data))
	}
	l, err := cs.activeLease(req.Handle)
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revoked { // the master took the lease back while we waited for l.mu
		return nil, fmt.Errorf("lease on chunk %d was revoked", req.Handle)
	}
	l.serial++
	if err := cs.store.writeAt(req.Handle, req.Offset, data); err != nil {
		return nil, err
	}
	apply := &rpc.ApplyMutationReq{
		Handle: req.Handle,
		Serial: l.serial,
		DataID: req.DataID,
		Offset: req.Offset,
	}
	if err := forward(l.secondaries, apply); err != nil {
		return nil, err
	}
	cs.pushed.drop(req.DataID)
	slog.Debug("write applied", "chunk", req.Handle, "serial", l.serial, "offset", req.Offset, "bytes", len(data))
	return nil, nil
}

func forward(secondaries []common.ServerAddr, req *rpc.ApplyMutationReq) error {
	errs := make([]error, len(secondaries))
	var wg sync.WaitGroup
	for i, addr := range secondaries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := rpc.Call(string(addr), rpc.MethodApplyMutation, req, nil); err != nil {
				errs[i] = fmt.Errorf("secondary %s: %w", addr, err)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// applyMutation runs on a secondary and does what the primary says, in the order the primary chose
func (cs *ChunkServer) applyMutation(req *rpc.ApplyMutationReq) (*rpc.Empty, error) {
	if !cs.store.has(req.Handle) {
		return nil, fmt.Errorf("chunk %d not found", req.Handle)
	}
	data, ok := cs.pushed.get(req.DataID)
	if !ok {
		return nil, fmt.Errorf("no pushed data for %q", req.DataID)
	}

	cs.mu.Lock()
	if req.Serial <= cs.applied[req.Handle] {
		cs.mu.Unlock()
		return nil, fmt.Errorf("chunk %d: serial %d already passed", req.Handle, req.Serial)
	}
	cs.applied[req.Handle] = req.Serial
	cs.mu.Unlock()

	if req.Pad { // record didn't fit: pad to chunk end instead of writing it
		data = make([]byte, cs.cfg.ChunkSize-req.Offset)
	}
	if err := cs.store.writeAt(req.Handle, req.Offset, data); err != nil {
		return nil, err
	}
	cs.pushed.drop(req.DataID)
	return nil, nil
}

//why push buffer?
//when a client pushes bytes, they sit in a map under their DataID and are not written to the chunk yet immediately
//put stores them , get fetches them, drop removes them after a successful write, expire deletes anything older than a min
