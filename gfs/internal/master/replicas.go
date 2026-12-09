package master

import (
	"cmp"
	"log/slog"
	"slices"
	"sort"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

//the replica management
// the master owns every decisions about where copies a chunk live:
//	 placement
//	re-replication
//	 rebalancing

//all three run in 1 bg loop. orders reach chunkservers embedded within the heartbeat replies, and the copying happens chunkserver to chunkserver

//the master never touches chunk data

// this loop runs re-replication, gc , and rebalancing once per heartbeat interval
func (m *Master) maintenanceLoop() {
	ticker := time.NewTicker(m.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.mu.Lock()
			m.collectGarbage()
			m.replicate()
			m.rebalance()
			m.mu.Unlock()
		case <-m.done:
			return
		}
	}
}

// how long a clone may take before it is considered failed
func (m *Master) cloneTimeout() time.Duration { return 20 * m.cfg.HeartbeatInterval }

// pickservers chooses up to n live servers for new replicas, skipping those in exclude.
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

// replicate brings every chunk back to exactly replicationfactor copies
func (m *Master) replicate() {
	type need struct {
		h    common.ChunkHandle
		c    *chunk
		live []common.ServerAddr
	}
	var under []need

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
		case len(live)+len(c.cloning) < m.cfg.ReplicationFactor:
			under = append(under, need{h, c, live})
		case len(live) > m.cfg.ReplicationFactor && len(c.cloning) == 0:
			m.removeExtraReplica(h, c, live)
		}
	}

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
		missing := m.cfg.ReplicationFactor - len(u.live) - len(u.c.cloning)
		for _, target := range m.pickServers(missing, exclude) {
			m.scheduleClone(u.h, u.c, u.live[0], target)
		}
	}
}

func (m *Master) scheduleClone(h common.ChunkHandle, c *chunk, source, target common.ServerAddr) {
	s := m.servers[target]
	s.clones = append(s.clones, rpc.CloneTask{Handle: h, Version: c.version, Source: source})
	c.cloning[target] = time.Now()
	slog.Info("re-replicating chunk", "chunk", h, "from", source, "to", target)
}

func (m *Master) removeExtraReplica(h common.ChunkHandle, c *chunk, live []common.ServerAddr) {
	victim := slices.MinFunc(live, func(a, b common.ServerAddr) int {
		return cmp.Compare(m.servers[a].freeBytes, m.servers[b].freeBytes)
	})
	delete(c.replicas, victim)
	m.servers[victim].deleting[h] = true
	slog.Info("removing extra replica", "chunk", h, "from", victim)
}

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
		if len(m.liveReplicas(c)) != m.cfg.ReplicationFactor {
			continue // under- or over-replicated chunks are replicate()'s job
		}
		// Copy to the empty server. The chunk is then over-replicated, and
		// replicate() removes the copy on the fullest server.
		m.scheduleClone(h, c, fullest.addr, emptiest.addr)
		return
	}
}

// rebalance moves one chunk at a time towards balance. If any clone or delete is still in flight, it waits. Otherwise it compares the fullest and emptiest live servers. If they differ by more than one chunk's worth, it finds a chunk on the fullest server that is properly replicated,
