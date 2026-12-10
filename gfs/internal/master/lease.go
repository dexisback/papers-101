package master

import (
	"fmt"
	"slices"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func leaseResponse(h common.ChunkHandle, c *chunk) *rpc.FindLeaseHolderResp {
	return &rpc.FindLeaseHolderResp{
		Handle:      h,
		Version:     c.version,
		Primary:     c.primary,
		Secondaries: slices.Clone(c.secondaries),
	}
}

func (m *Master) findLeaseHolder(req *rpc.FindLeaseHolderReq) (*rpc.FindLeaseHolderResp, error) {
	if req.ChunkIndex < 0 {
		return nil, fmt.Errorf("bad chunk index %d", req.ChunkIndex)
	}
	handle, err := m.allocateChunk(req.Path, req.ChunkIndex)
	if err != nil {
		return nil, err
	}
	// if a snapshot shares this chunk, give the file its own copy before anyone writes to it
	handle, err = m.copyOnWrite(req.Path, req.ChunkIndex, handle)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	c := m.chunks[handle]
	m.mu.RUnlock()

	c.grantMu.Lock()
	defer c.grantMu.Unlock()

	m.mu.RLock()
	if c.hasLease() {
		resp := leaseResponse(handle, c)
		m.mu.RUnlock()
		return resp, nil
	}
	//right after restart, we wait out for any lease we may have
	if time.Now().Before(m.leaseGraceUntil) {
		m.mu.RUnlock()
		return nil, fmt.Errorf("master recovering, no new leases until %s", m.leaseGraceUntil.Format(time.TimeOnly))
	}

	replicas := m.liveReplicas(c)
	newVersion := c.version + 1
	m.mu.RUnlock()

	if len(replicas) == 0 {
		return nil, fmt.Errorf("chunk %d has no live replicas", handle)
	}

	primary := replicas[0]
	var secondaries []common.ServerAddr
	for _, addr := range replicas[1:] {
		up := &rpc.UpdateVersionReq{Handle: handle, Version: newVersion}
		if err := rpc.Call(string(addr), rpc.MethodUpdateVersion, up, nil); err == nil {
			secondaries = append(secondaries, addr)
		}
	}

	grant := &rpc.GrantLeaseReq{
		Handle:      handle,
		Version:     newVersion,
		Duration:    m.cfg.LeaseDuration,
		Secondaries: secondaries,
	}
	if err := rpc.Call(string(primary), rpc.MethodGrantLease, grant, nil); err != nil {
		return nil, fmt.Errorf("granting lease on chunk %d to %s: %w", handle, primary, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	// c.version = newVersion  //the new version is now logged (commit applies it, so the master remembers its after a restart)
	//logged (commit applies it), so the master rememebers it after a restart
	if err := m.commit(logRecord{Op: opVersion, Handle: handle, Version: newVersion}); err != nil {
		return nil, err
	}

	c.primary = primary
	c.secondaries = secondaries
	c.leaseExpiry = time.Now().Add(m.cfg.LeaseDuration)
	c.replicas = map[common.ServerAddr]bool{primary: true}
	for _, addr := range secondaries {
		c.replicas[addr] = true
	}
	return leaseResponse(handle, c), nil
}
