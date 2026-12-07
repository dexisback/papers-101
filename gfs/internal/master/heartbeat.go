package master

import (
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
}

// liveservers returns servers that heartbeated recently. caller holds m.mu
func (m *Master) liveServers() []*server {
	var live []*server
	for _, s := range m.servers {
		if time.Since(s.lastBeat) < 3*m.cfg.HeartbeatInterval {
			live = append(live, s)
		}
	}
	return live
}

func (m *Master) heartbeat(req *rpc.HeartbeatReq) (*rpc.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.servers[req.Addr]
	if !ok {
		s = &server{addr: req.Addr, chunks: make(map[common.ChunkHandle]bool)}
		m.servers[req.Addr] = s
	}
	s.rack = req.Rack //set racks, freebytes, and lastbeat time
	s.freeBytes = req.FreeBytes
	s.lastBeat = time.Now()

	reported := make(map[common.ChunkHandle]bool) //{chunkID : true/false}
	for _, info := range req.Chunks {
		c, ok := m.chunks[info.Handle]
		if !ok || info.Version != c.version {
			continue
		}
		c.replicas[req.Addr] = true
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

	return &rpc.HeartbeatResp{LeaseDuration: m.cfg.LeaseDuration}, nil
}
