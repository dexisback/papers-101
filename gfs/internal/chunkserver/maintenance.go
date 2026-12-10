package chunkserver

import (
	"log/slog"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

// snapshotChunk is copy-on-write (paper 3.4). after a snapshot two files share chunk Old.
// before the first write to it, the master asks every server holding Old to make a private
// copy New. the copy is made from local disk, so no chunk data crosses the network.
func (cs *ChunkServer) snapshotChunk(req *rpc.SnapshotChunkReq) (*rpc.Empty, error) {
	data, err := cs.store.read(req.Old, 0, cs.cfg.ChunkSize) // checksums verified here
	if err != nil {
		return nil, err
	}
	if err := cs.store.remove(req.New); err != nil { // leftover from an earlier failed try
		return nil, err
	}
	if err := cs.store.create(req.New, req.Version); err != nil {
		return nil, err
	}
	if len(data) > 0 {
		if err := cs.store.writeAt(req.New, 0, data); err != nil {
			cs.store.remove(req.New)
			return nil, err
		}
	}
	slog.Debug("copy-on-write", "server", cs.Addr(), "old", req.Old, "new", req.New, "bytes", len(data))
	return nil, nil
}

// the master's orders come back in every heartbeat reply (paper 4.3, 4.4):
// Delete: drop a chunk (gc'd orphan, stale version, corrupt, or an extra replica)
// Clone:  copy a chunk from another server (re-replication or rebalancing)
func (cs *ChunkServer) handleOrders(resp *rpc.HeartbeatResp) {
	for _, h := range resp.Delete {
		cs.deleteChunk(h)
	}
	for _, task := range resp.Clone {
		cs.mu.Lock()
		busy := cs.cloning[task.Handle]
		cs.cloning[task.Handle] = true
		cs.mu.Unlock()
		if !busy {
			go cs.clone(task)
		}
	}
}

func (cs *ChunkServer) deleteChunk(h common.ChunkHandle) {
	cs.mu.Lock()
	if cs.cloning[h] { // a clone in progress owns this handle; the order repeats next heartbeat
		cs.mu.Unlock()
		return
	}
	delete(cs.leases, h)
	delete(cs.applied, h)
	cs.mu.Unlock()
	if err := cs.store.remove(h); err != nil {
		slog.Warn("delete chunk", "server", cs.Addr(), "chunk", h, "err", err)
		return
	}
	slog.Info("chunk deleted", "server", cs.Addr(), "chunk", h)
}

// clone copies a chunk from task.Source. the source reads through its checksums,
// so a corrupt copy is never spread. on failure nothing is left behind; the master
// times the clone out and schedules it again.
func (cs *ChunkServer) clone(task rpc.CloneTask) {
	defer func() {
		cs.mu.Lock()
		delete(cs.cloning, task.Handle)
		cs.mu.Unlock()
	}()
	var resp rpc.ReadChunkResp
	req := &rpc.ReadChunkReq{Handle: task.Handle, Offset: 0, Length: cs.cfg.ChunkSize}
	if err := rpc.Call(string(task.Source), rpc.MethodReadChunk, req, &resp); err != nil {
		slog.Warn("clone: reading source", "server", cs.Addr(), "chunk", task.Handle, "source", task.Source, "err", err)
		return
	}
	if err := cs.store.remove(task.Handle); err != nil { // an old stale copy, if any
		slog.Warn("clone: clearing old copy", "chunk", task.Handle, "err", err)
		return
	}
	if err := cs.store.create(task.Handle, task.Version); err != nil {
		slog.Warn("clone: create", "chunk", task.Handle, "err", err)
		return
	}
	if len(resp.Data) > 0 {
		if err := cs.store.writeAt(task.Handle, 0, resp.Data); err != nil {
			cs.store.remove(task.Handle)
			slog.Warn("clone: write", "chunk", task.Handle, "err", err)
			return
		}
	}
	slog.Info("chunk cloned", "server", cs.Addr(), "chunk", task.Handle, "from", task.Source, "bytes", len(resp.Data))
}

// reportable is store.list() minus chunks still being cloned, so the master
// never counts a half-written copy as a replica.
func (cs *ChunkServer) reportable() []rpc.ChunkInfo {
	all := cs.store.list()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	out := all[:0]
	for _, info := range all {
		if !cs.cloning[info.Handle] {
			out = append(out, info)
		}
	}
	return out
}
