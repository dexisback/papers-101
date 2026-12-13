package master

import (
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

//according to the paper, gfs servers keeps diagnostics of major events (servers going up/down) and every rpc request and response

//log every rpc req and resp by the rpc package
// events are logged by whoever sees them
// add "-v" in master or chunkserver to see debug lines

func (m *Master) noticeDeadServers() {
	for _, s := range m.servers {
		if !s.down && !m.alive(s) {
			s.down = true
			slog.Warn("chunkserver down", "server", s.addr, "silent_for", time.Since(s.lastBeat).Round(time.Millisecond), "chunks", len(s.chunks))
		}
	}
}

// status handles the Status RPC: a snapshot of this master's view.
func (m *Master) status(*rpc.Empty) (*rpc.StatusResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	resp := &rpc.StatusResp{Shadow: m.isShadow(), Seq: m.seq, Chunks: len(m.chunks)}
	for p := range m.files {
		if strings.HasPrefix(p, hiddenPrefix) {
			resp.Deleted++
		} else {
			resp.Files++
		}
	}
	m.computeWanted()
	for h, c := range m.chunks {
		live := len(m.liveReplicas(c))
		switch {
		case live == 0:
			resp.Lost++
		case live < m.want(h):
			resp.UnderReplicated++
		}
	}
	for _, s := range m.servers {
		resp.Servers = append(resp.Servers, rpc.ServerStatus{
			Addr:      s.addr,
			Rack:      s.rack,
			Alive:     m.alive(s),
			FreeBytes: s.freeBytes,
			Chunks:    len(s.chunks),
		})
	}
	sort.Slice(resp.Servers, func(i, j int) bool { return resp.Servers[i].Addr < resp.Servers[j].Addr })
	return resp, nil
}
