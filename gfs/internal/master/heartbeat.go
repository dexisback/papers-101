package master

import (
	"log/slog"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type server struct {
	addr      common.ServerAddr
	rack      string
	freeBytes int64
	lastBeat  time.Time
	chunks    map[common.ChunkHandle]bool

	// Orders waiting for this server's next heartbeat. The master never calls
	// chunkservers for maintenance; it answers their heartbeats with
	// instructions.
	deleting map[common.ChunkHandle]bool // chunks this server should delete; resent until it does
	clones   []rpc.CloneTask             // chunks this server should copy from elsewhere; sent once

	down bool
}

func newServer(addr common.ServerAddr) *server {
	return &server{
		addr:     addr,
		chunks:   make(map[common.ChunkHandle]bool),
		deleting: make(map[common.ChunkHandle]bool),
	}
}

func (m *Master) alive(s *server) bool {
	return time.Since(s.lastBeat) < 3*m.cfg.HeartbeatInterval
}

// liveServers returns servers that heartbeated recently. Caller holds m.mu.
func (m *Master) liveServers() []*server {
	var live []*server
	for _, s := range m.servers {
		if m.alive(s) {
			live = append(live, s)
		}
	}
	return live
}

// liveReplicas returns the replicas of c whose server is alive. Caller holds m.mu.
func (m *Master) liveReplicas(c *chunk) []common.ServerAddr {
	var addrs []common.ServerAddr
	for addr := range c.replicas {
		if s, ok := m.servers[addr]; ok && m.alive(s) {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

// heartbeat is a chunkserver's periodic report. The master uses it to learn
// where chunks live, spot dead servers, renew leases, and hand out orders.
// It also decides which of the reported chunks must be deleted
// (orphans, stale replicas, corrupt copies) and delivers queued clone orders.
func (m *Master) heartbeat(req *rpc.HeartbeatReq) (*rpc.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	s, ok := m.servers[req.Addr]
	if !ok {
		s = newServer(req.Addr)
		m.servers[req.Addr] = s
		slog.Info("chunkserver up", "server", req.Addr, "rack", req.Rack, "chunks", len(req.Chunks))
	} else if s.down {
		s.down = false
		slog.Info("chunkserver back up", "server", req.Addr, "chunks", len(req.Chunks))
	}
	s.rack = req.Rack
	s.freeBytes = req.FreeBytes
	s.lastBeat = now

	// A delete order is done once the server stops holding the chunk (it's in
	// neither the chunk list nor the corrupt list).
	held := make(map[common.ChunkHandle]bool)
	for _, info := range req.Chunks {
		held[info.Handle] = true
	}
	for _, h := range req.Corrupt {
		held[h] = true
	}
	for h := range s.deleting {
		if !held[h] {
			delete(s.deleting, h)
		}
	}

	reported := make(map[common.ChunkHandle]bool)
	for _, info := range req.Chunks {
		if s.deleting[info.Handle] { // already told to delete it; don't count it
			if c, ok := m.chunks[info.Handle]; ok {
				delete(c.replicas, req.Addr)
			}
			continue
		}
		c, ok := m.chunks[info.Handle]
		if !ok {
			// A chunk the master doesn't know is an orphan (its file was deleted, or
			// its creation never finished), unless it is being created right now.
			if !m.pending[info.Handle] {
				s.deleting[info.Handle] = true
			}
			continue
		}
		// A higher version means the master failed after telling a replica
		// about a new lease; it adopts the higher number.
		if info.Version > c.version {
			rec := logRecord{Op: opVersion, Handle: info.Handle, Version: info.Version}
			if err := m.commit(rec); err != nil {
				slog.Error("adopting higher version", "chunk", info.Handle, "err", err)
				continue
			}
		}
		if info.Version < c.version {
			// A lower version means this replica missed mutations while it was down:
			// it's stale. It's never handed to clients, and it gets deleted.
			slog.Info("stale replica", "server", req.Addr, "chunk", info.Handle, "has", info.Version, "want", c.version)
			delete(c.replicas, req.Addr)
			s.deleting[info.Handle] = true
			continue
		}
		c.replicas[req.Addr] = true
		delete(c.cloning, req.Addr) // if this was a clone, it's finished
		reported[info.Handle] = true
	}
	for h := range s.chunks {
		if !reported[h] {
			if c, ok := m.chunks[h]; ok {
				delete(c.replicas, req.Addr)
			}
		}
	}
	s.chunks = reported

	// Checksum failures reported by the chunkserver. The corrupt copy
	// is missing from req.Chunks, so it already left the replica set above.
	for _, h := range req.Corrupt {
		c, ok := m.chunks[h]
		if ok {
			delete(c.replicas, req.Addr)
		}
		// Delete the bad copy once the chunk has enough good ones again (or
		// nobody needs it). Until then keep it: the master may choose this very
		// server as a clone target, and the clone simply replaces the bad copy
		// (clone first, then delete).
		if !ok || len(m.liveReplicas(c)) >= m.want(h) {
			s.deleting[h] = true
		}
	}

	resp := &rpc.HeartbeatResp{LeaseDuration: m.cfg.LeaseDuration}
	for _, h := range req.ExtendLease {
		c, ok := m.chunks[h]
		// Also require the lease's replicas to be healthy. If one died or
		// went bad, every mutation on this chunk fails until a new lease picks
		// a new replica set, so we let this lease run out instead.
		if ok && c.primary == req.Addr && c.hasLease() && m.leaseReplicasHealthy(c) {
			c.leaseExpiry = now.Add(m.cfg.LeaseDuration)
			resp.LeaseExtended = append(resp.LeaseExtended, h)
		}
	}

	// Hand over this server's orders.
	for h := range s.deleting {
		resp.Delete = append(resp.Delete, h)
	}
	resp.Clone = s.clones
	s.clones = nil
	return resp, nil
}

// leaseReplicasHealthy reports whether the lease's primary and every
// secondary still hold a good copy: server alive, and still counted as a
// replica (a corrupt or stale copy is dropped from c.replicas by heartbeat).
// Caller holds m.mu.
func (m *Master) leaseReplicasHealthy(c *chunk) bool {
	for _, addr := range append([]common.ServerAddr{c.primary}, c.secondaries...) {
		if s, ok := m.servers[addr]; !ok || !m.alive(s) || !c.replicas[addr] {
			return false
		}
	}
	return true
}

func (m *Master) LiveServers() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.liveServers())
}
