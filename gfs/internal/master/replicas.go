package master

// Replica management.
//
// The master owns every decision about where copies of a chunk live:
//
//   - Placement: new chunks go on servers with the most free space, spread
//     over as many racks as possible, so one rack's switch or power failing
//     doesn't take out every copy.
//   - Re-replication: when a chunk has fewer live copies than the
//     replication factor (a server died, a copy was corrupt or stale), the
//     master picks a new server and tells it to copy the chunk from a
//     healthy replica. Chunks that lost the most copies go first.
//   - Rebalancing: from time to time, move a copy from the fullest server
//     to the emptiest one. That's just "clone to the empty server", which
//     makes the chunk over-replicated, and then "remove the extra copy from
//     the fullest server".
//   - Replication levels: each file can ask for its own number of copies,
//     e.g. raising the replication factor of a hot file so reads spread
//     over more servers.
//
// All three run in one background loop. Orders reach chunkservers inside
// heartbeat replies (heartbeat.go), and the copying itself happens
// chunkserver to chunkserver (chunkserver/maintenance.go). The master never
// touches chunk data.

import (
	"cmp"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

// maintenanceLoop runs GC, re-replication and rebalancing once per heartbeat interval.
func (m *Master) maintenanceLoop() {
	ticker := time.NewTicker(m.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.mu.Lock()
			m.noticeDeadServers()
			m.collectGarbage()
			m.replicate()
			m.rebalance()
			m.mu.Unlock()
		case <-m.done:
			return
		}
	}
}

// How long a clone may take before we give up on it and try elsewhere.
func (m *Master) cloneTimeout() time.Duration { return 20 * m.cfg.HeartbeatInterval }

// pickServers chooses up to n live servers for new replicas, skipping those in
// exclude. Most free space first, but one server per rack before reusing a
// rack. Caller holds m.mu.
func (m *Master) pickServers(n int, exclude map[common.ServerAddr]bool) []common.ServerAddr {
	var candidates []*server
	for _, s := range m.liveServers() {
		if !exclude[s.addr] {
			candidates = append(candidates, s)
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].freeBytes > candidates[j].freeBytes })

	// Racks already used by the excluded servers (the chunk's current
	// copies) count as taken, so new copies prefer other racks.
	usedRacks := make(map[string]bool)
	for addr := range exclude {
		if s, ok := m.servers[addr]; ok {
			usedRacks[s.rack] = true
		}
	}

	var picked []common.ServerAddr
	taken := make(map[common.ServerAddr]bool)
	// Pass 1: at most one server per new rack. Pass 2: fill up with anyone.
	for pass := 1; pass <= 2 && len(picked) < n; pass++ {
		for _, s := range candidates {
			if len(picked) == n {
				break
			}
			if taken[s.addr] || (pass == 1 && usedRacks[s.rack]) {
				continue
			}
			picked = append(picked, s.addr)
			taken[s.addr] = true
			usedRacks[s.rack] = true
		}
	}
	return picked
}

// factorOf is how many copies of each chunk file f wants.
func (m *Master) factorOf(f *file) int {
	if f.replication > 0 {
		return f.replication
	}
	return m.cfg.ReplicationFactor
}

// computeWanted works out every chunk's target copy count: the highest level
// among the files that use it (after a snapshot, two files can share a
// chunk). Chunks no file uses keep the default. Caller holds m.mu.
func (m *Master) computeWanted() {
	m.wanted = make(map[common.ChunkHandle]int, len(m.chunks))
	for _, f := range m.files {
		n := m.factorOf(f)
		for _, h := range f.chunks {
			m.wanted[h] = max(m.wanted[h], n)
		}
	}
}

// want returns chunk h's target copy count, as of the last computeWanted.
func (m *Master) want(h common.ChunkHandle) int {
	if n, ok := m.wanted[h]; ok {
		return n
	}
	return m.cfg.ReplicationFactor
}

// setReplication handles the SetReplication RPC. Only the target changes
// here; the background loop then adds or removes copies to match it.
func (m *Master) setReplication(req *rpc.SetReplicationReq) (*rpc.Empty, error) {
	if req.Factor < 1 {
		return nil, fmt.Errorf("replication factor must be at least 1, got %d", req.Factor)
	}
	defer m.ns.lockForChange(req.Path)()
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.files[req.Path]; !ok || strings.HasPrefix(req.Path, hiddenPrefix) {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	return nil, m.commit(logRecord{Op: opSetRepl, Path: req.Path, Factor: req.Factor})
}

// replicate brings every chunk back to exactly as many copies as it wants.
// Caller holds m.mu.
func (m *Master) replicate() {
	type need struct {
		h    common.ChunkHandle
		c    *chunk
		live []common.ServerAddr
	}
	var under []need
	m.computeWanted()

	for h, c := range m.chunks {
		// Forget clones that never finished, so they can be retried.
		for addr, at := range c.cloning {
			if time.Since(at) > m.cloneTimeout() {
				delete(c.cloning, addr)
			}
		}
		// Leave chunks with an active lease alone: a copy taken while writes
		// are flowing would miss some of them (the new copy isn't in the
		// lease's replica set). Their turn comes when the lease lapses.
		if c.hasLease() {
			continue
		}
		live := m.liveReplicas(c)
		switch {
		case len(live) == 0:
			// Every copy is gone; nothing to copy from.
		case len(live)+len(c.cloning) < m.want(h):
			under = append(under, need{h, c, live})
		case len(live) > m.want(h) && len(c.cloning) == 0:
			m.removeExtraReplica(h, c, live)
		}
	}

	// Most urgent first, i.e. the chunks missing the most copies.
	sort.Slice(under, func(i, j int) bool { return len(under[i].live) < len(under[j].live) })

	for _, u := range under {
		exclude := make(map[common.ServerAddr]bool)
		for _, addr := range u.live {
			exclude[addr] = true
		}
		for addr := range u.c.cloning {
			exclude[addr] = true
		}
		// A server still deleting an old copy of this chunk must finish that
		// first, or its delete order would wipe out the fresh clone.
		for addr, s := range m.servers {
			if s.deleting[u.h] {
				exclude[addr] = true
			}
		}
		missing := m.want(u.h) - len(u.live) - len(u.c.cloning)
		for _, target := range m.pickServers(missing, exclude) {
			m.scheduleClone(u.h, u.c, u.live[0], target)
		}
	}
}

// scheduleClone queues "copy chunk h from source" for target's next heartbeat.
// Caller holds m.mu.
func (m *Master) scheduleClone(h common.ChunkHandle, c *chunk, source, target common.ServerAddr) {
	s := m.servers[target]
	s.clones = append(s.clones, rpc.CloneTask{Handle: h, Version: c.version, Source: source})
	c.cloning[target] = time.Now()
	slog.Info("re-replicating chunk", "chunk", h, "from", source, "to", target)
}

// removeExtraReplica drops one copy of an over-replicated chunk: the one on
// the server with the least free space. Caller holds m.mu.
func (m *Master) removeExtraReplica(h common.ChunkHandle, c *chunk, live []common.ServerAddr) {
	victim := slices.MinFunc(live, func(a, b common.ServerAddr) int {
		return cmp.Compare(m.servers[a].freeBytes, m.servers[b].freeBytes)
	})
	delete(c.replicas, victim)
	m.servers[victim].deleting[h] = true
	slog.Info("removing extra replica", "chunk", h, "from", victim)
}

// rebalance moves one chunk from the fullest live server to the emptiest when
// their free space differs by more than one chunk. It moves at most one chunk
// at a time cluster-wide, so a new empty server fills up gradually instead of
// being hit with every copy at once. Caller holds m.mu.
func (m *Master) rebalance() {
	for _, c := range m.chunks {
		if len(c.cloning) > 0 {
			return // a clone or move is still in flight
		}
	}
	for _, s := range m.servers {
		if len(s.deleting) > 0 {
			return // an extra copy is still being removed
		}
	}

	live := m.liveServers()
	if len(live) < 2 {
		return
	}
	byFree := func(a, b *server) int { return cmp.Compare(a.freeBytes, b.freeBytes) }
	fullest := slices.MinFunc(live, byFree)
	emptiest := slices.MaxFunc(live, byFree)
	if emptiest.freeBytes-fullest.freeBytes <= m.cfg.ChunkSize {
		return
	}

	for h := range fullest.chunks {
		c, ok := m.chunks[h]
		if !ok || c.hasLease() || c.replicas[emptiest.addr] {
			continue
		}
		if len(m.liveReplicas(c)) != m.want(h) {
			continue // under- or over-replicated chunks are replicate()'s job
		}
		// Copy to the empty server. The chunk is then over-replicated, and
		// replicate() removes the copy on the fullest server.
		m.scheduleClone(h, c, fullest.addr, emptiest.addr)
		return
	}
}
