package master

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

//cant have just a single master, because then single point of failure
//solutions:
//1 : replicate the master's state. every oplog is copied to other machines
//2: shadow masters. they replay the same log and replicate the master's state
//a change counts as committed only once it is on disk locally and on all of them. If the master's machine dies, a new master process can be started elsewhere from that copy of the log and clients find it through a DNS name

// how a shadow stays in sync:
// 1: Every record carries Sequence number, A shadow accepts a record N only if it has N-1. Anything else means it missed something
// 2: Then the primary sends its whole state ( a checkpoint ) once, and carries on sending records from there.
var errReadOnly = errors.New("read-only shadow master: send changes to the primary")

// start a read-only shadow at the address of primary
func NewShadow(cfg common.Config, addr, dir, primaryAddr string) (*Master, error) {
	return newMaster(cfg, addr, dir, primaryAddr)
}

func (m *Master) isShadow() bool { return m.shadowOf != "" }

// ReplicateTo makes this primary copy every future log record to the given shadows, and brings them upto date right away
func (m *Master) ReplicateTo(shadows ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.replicas = shadows
	for _, addr := range shadows {
		if err := m.syncShadow(addr); err != nil {
			slog.Warn("shadow not reachable yet; it will be synced on the next change", "shadow", addr, "err", err)
		}
	}
}

//Primary side:

// send one record to every shadow:
func (m *Master) shipLog(r logRecord) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	var errs []error
	for _, addr := range m.replicas {
		err := rpc.Call(addr, rpc.MethodReplicateLog, &rpc.ReplicateLogReq{Record: raw}, nil)
		if err != nil {
			// The record itself is already part of the state we send.
			err = m.syncShadow(addr)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("shadow %s: %w", addr, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("log not replicated: %w", errors.Join(errs...))
	}
	return nil
}

// send master's full state to one shadow:
func (m *Master) syncShadow(addr string) error {
	raw, err := json.Marshal(m.snapshot(0))
	if err != nil {
		return err
	}
	if err := rpc.Call(addr, rpc.MethodInstallState, &rpc.InstallStateReq{State: raw}, nil); err != nil {
		return err
	}
	slog.Info("shadow brought up to date", "shadow", addr, "seq", m.seq)
	return nil
}

//shadow side:

func (m *Master) registerShadowHandlers() {
	// Reads work exactly as on the primary.
	rpc.Handle(m.srv, rpc.MethodListFiles, m.listFiles)
	rpc.Handle(m.srv, rpc.MethodGetFileInfo, m.getFileInfo)
	rpc.Handle(m.srv, rpc.MethodGetLocations, m.getChunkLocations)
	rpc.Handle(m.srv, rpc.MethodStatus, m.status)
	// Chunkservers heartbeat here too, so the shadow knows chunk locations.
	rpc.Handle(m.srv, rpc.MethodHeartbeat, m.shadowHeartbeat)
	// The primary feeds us its log.
	rpc.Handle(m.srv, rpc.MethodReplicateLog, m.replicateLog)
	rpc.Handle(m.srv, rpc.MethodInstallState, m.installState)
	// Every change is refused with a clear message.
	rejectOnShadow[rpc.CreateFileReq](m, rpc.MethodCreateFile)
	rejectOnShadow[rpc.DeleteFileReq](m, rpc.MethodDeleteFile)
	rejectOnShadow[rpc.FindLeaseHolderReq](m, rpc.MethodFindLeaseHolder)
	rejectOnShadow[rpc.SnapshotReq](m, rpc.MethodSnapshot)
	rejectOnShadow[rpc.UndeleteReq](m, rpc.MethodUndelete)
	rejectOnShadow[rpc.SetReplicationReq](m, rpc.MethodSetReplication)
}

func rejectOnShadow[Req any](m *Master, method string) {
	rpc.Handle(m.srv, method, func(*Req) (*rpc.Empty, error) { return nil, errReadOnly })
}

// store and apply one record from the primary, but only if its the only one:
func (m *Master) replicateLog(req *rpc.ReplicateLogReq) (*rpc.Empty, error) {
	var r logRecord
	if err := json.Unmarshal(req.Record, &r); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case r.Seq <= m.seq:
		return nil, nil // already have it (a retry)
	case r.Seq != m.seq+1:
		return nil, fmt.Errorf("log gap: have %d, got %d", m.seq, r.Seq)
	}
	return nil, m.persist(r)
}

// replace shadow ka entire state with the primary's state, and make it durable:
func (m *Master) installState(req *rpc.InstallStateReq) (*rpc.Empty, error) {
	var cp checkpointData
	if err := json.Unmarshal(req.State, &cp); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadState(&cp)

	gen := m.log.gen + 1
	next, err := openLog(m.dir, gen)
	if err != nil {
		return nil, err
	}
	m.log.close()
	m.log = next
	m.sinceCheckpoint = 0
	if err := writeCheckpoint(m.dir, m.snapshot(gen)); err != nil {
		return nil, err
	}
	removeLogsBefore(m.dir, gen)
	return nil, nil
}

// shadowheartbeat is a simplified heartbeat, learn which server holds which chunk , nothin else:
func (m *Master) shadowHeartbeat(req *rpc.HeartbeatReq) (*rpc.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.servers[req.Addr]
	if !ok {
		s = newServer(req.Addr)
		m.servers[req.Addr] = s
	}
	s.rack, s.freeBytes, s.lastBeat = req.Rack, req.FreeBytes, time.Now()

	reported := make(map[common.ChunkHandle]bool)
	for _, info := range req.Chunks {
		if c, ok := m.chunks[info.Handle]; ok && info.Version >= c.version {
			c.replicas[req.Addr] = true
			reported[info.Handle] = true
		}
	}
	for h := range s.chunks {
		if c, ok := m.chunks[h]; ok && !reported[h] {
			delete(c.replicas, req.Addr)
		}
	}
	s.chunks = reported
	return &rpc.HeartbeatResp{}, nil
}
