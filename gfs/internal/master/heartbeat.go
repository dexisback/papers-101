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

	deleting map[common.ChunkHandle]bool
	clones   []rpc.CloneTask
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

// liveservers returns servers that heartbeated recently. caller holds m.mu
func (m *Master) liveServers() []*server {
	var live []*server
	for _, s := range m.servers {
		// if time.Since(s.lastBeat) < 3*m.cfg.HeartbeatInterval {
		// 	live = append(live, s)
		// }
		if m.alive(s) {
			live = append(live, s)
		}
	}
	return live
}

func (m *Master) liveReplicas(c *chunk) []common.ServerAddr {
	var addrs []common.ServerAddr
	for addr := range c.replicas {
		if s, ok := m.servers[addr]; ok && m.alive(s) {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func (m *Master) heartbeat(req *rpc.HeartbeatReq) (*rpc.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	s, ok := m.servers[req.Addr]
	if !ok {
		// s = &server{addr: req.Addr, chunks: make(map[common.ChunkHandle]bool)}
		s = newServer(req.Addr)
		m.servers[req.Addr] = s
	}
	s.rack = req.Rack //set racks, freebytes, and lastbeat time
	s.freeBytes = req.FreeBytes
	s.lastBeat = now

	held := make(map[common.ChunkHandle]bool)
	for _, info := range req.Chunks {
		held[info.Handle] = true
	}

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

	reported := make(map[common.ChunkHandle]bool) //{chunkID : true/false}
	for _, info := range req.Chunks {
		if s.deleting[info.Handle] {
			if c, ok := m.chunks[info.Handle]; ok {
				delete(c.replicas, req.Addr)
			}
			continue
		}
		c, ok := m.chunks[info.Handle]
		if !ok {
			if !m.pending[info.Handle] {
				s.deleting[info.Handle] = true
			}
			continue
		}
		if info.Version > c.version {
			rec := logRecord{Op: opVersion, Handle: info.Handle, Version: info.Version}
			if err := m.commit(rec); err != nil {
				slog.Error("adopting higher version", "chunk", info.Handle, "err", err)
				continue
			}
			c.version = info.Version
		}
		if info.Version < c.version {
			slog.Info("stale replica", "server", req.Addr, "chunk", info.Handle, "has", info.Version, "want", c.version)
			delete(c.replicas, req.Addr)
			s.deleting[info.Handle] = true
			continue
		}

		c.replicas[req.Addr] = true
		delete(c.cloning, req.Addr)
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
	// for _, h := range req.Corrupt {
	// 	if c, ok := m.chunks[h]; ok && c.replicas[req.Addr] {
	// 		delete(c.replicas, req.Addr)
	// 	}
	// 	slog.Warn("chunkserver reported a corrupt replica", "server", req.Addr, "chunk", h)
	// }
	for _, h := range req.Corrupt {
		c, ok := m.chunks[h]
		if ok {
			delete(c.replicas, req.Addr)
		}
		if !ok || len(m.liveReplicas(c)) >= m.cfg.ReplicationFactor {
			s.deleting[h] = true
		}
	}
	resp := &rpc.HeartbeatResp{LeaseDuration: m.cfg.LeaseDuration}
	for _, h := range req.ExtendLease {
		c, ok := m.chunks[h]
		if ok && c.primary == req.Addr && c.hasLease() {
			c.leaseExpiry = now.Add(m.cfg.LeaseDuration)
			resp.LeaseExtended = append(resp.LeaseExtended, h)
		}
	}
	for h := range s.deleting {
		resp.Delete = append(resp.Delete, h)
	}
	resp.Clone = s.clones
	s.clones = nil
	return resp, nil
}

func (m *Master) LiveServers() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.liveServers())
}
