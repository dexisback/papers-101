package master

import (
	"os"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

// restart closes m and starts a new master on the same directory: exactly what
// happens when the master process crashes and comes back.
func restart(t *testing.T, m *Master) *Master {
	t.Helper()
	m.Close()
	m2, err := New(m.cfg, "127.0.0.1:0", m.dir)
	if err != nil {
		t.Fatal(err)
	}
	go m2.Serve()
	t.Cleanup(func() { m2.Close() })
	return m2
}

func startMasterIn(t *testing.T, dir string) *Master {
	t.Helper()
	cfg := common.TestConfig()
	cfg.HeartbeatInterval = time.Second
	cfg.LeaseDuration = 500 * time.Millisecond
	m, err := New(cfg, "127.0.0.1:0", dir)
	if err != nil {
		t.Fatal(err)
	}
	go m.Serve()
	return m
}

// Namespace, chunk list, version and nextHandle all come back; locations don't.
func TestMetadataSurvivesRestart(t *testing.T) {
	m := startMasterIn(t, t.TempDir())
	for i := 0; i < 3; i++ {
		heartbeat(t, m, startFakeChunkServer(t))
	}
	call := func(m *Master, method string, req, resp any) error { return rpc.Call(m.Addr(), method, req, resp) }

	call(m, rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/keep"}, nil)
	call(m, rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/gone"}, nil)
	call(m, rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/gone"}, nil)
	var lease rpc.FindLeaseHolderResp
	if err := call(m, rpc.MethodFindLeaseHolder, &rpc.FindLeaseHolderReq{Path: "/keep", ChunkIndex: 0}, &lease); err != nil {
		t.Fatal(err)
	}

	m2 := restart(t, m)

	var list rpc.ListFilesResp
	call(m2, rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: "/"}, &list)
	if len(list.Paths) != 1 || list.Paths[0] != "/keep" {
		t.Fatalf("files after restart = %v", list.Paths)
	}

	m2.mu.RLock()
	f := m2.files["/keep"]
	c := m2.chunks[lease.Handle]
	next := m2.nextHandle
	m2.mu.RUnlock()
	if len(f.chunks) != 1 || f.chunks[0] != lease.Handle {
		t.Fatalf("chunk list after restart = %v", f.chunks)
	}
	if c.version != lease.Version {
		t.Fatalf("version after restart = %d, want %d", c.version, lease.Version)
	}
	if next < lease.Handle {
		t.Fatal("nextHandle went backwards: a handle could be reused")
	}
	if len(c.replicas) != 0 {
		t.Fatal("locations must not be persisted; they come from heartbeats")
	}
}

// §2.6.2: after a restart the master learns locations only from heartbeats.
func TestLocationsRebuiltFromHeartbeats(t *testing.T) {
	m := startMasterIn(t, t.TempDir())
	var addrs []common.ServerAddr
	for i := 0; i < 3; i++ {
		a := startFakeChunkServer(t)
		addrs = append(addrs, a)
		heartbeat(t, m, a)
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	h, err := m.allocateChunk("/f", 0)
	if err != nil {
		t.Fatal(err)
	}

	m2 := restart(t, m)
	req := &rpc.GetChunkLocationsReq{Path: "/f", ChunkIndex: 0}
	if err := rpc.Call(m2.Addr(), rpc.MethodGetLocations, req, &rpc.GetChunkLocationsResp{}); err == nil {
		t.Fatal("before any heartbeat the new master cannot know where the chunk is")
	}
	for _, a := range addrs {
		heartbeat(t, m2, a, rpc.ChunkInfo{Handle: h, Version: initialVersion})
	}
	var loc rpc.GetChunkLocationsResp
	if err := rpc.Call(m2.Addr(), rpc.MethodGetLocations, req, &loc); err != nil || len(loc.Replicas) != 3 {
		t.Fatalf("locations after heartbeats: %v %v", loc.Replicas, err)
	}
}

// State before the checkpoint comes from the checkpoint, state after from the log.
func TestCheckpointThenReplay(t *testing.T) {
	dir := t.TempDir()
	m := startMasterIn(t, dir)
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/before"}, nil)
	if err := m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/after"}, nil)

	gens, _ := listLogs(dir)
	if len(gens) != 1 {
		t.Fatalf("old logs should be removed after a checkpoint, have %v", gens)
	}

	m2 := restart(t, m)
	var list rpc.ListFilesResp
	rpc.Call(m2.Addr(), rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: "/"}, &list)
	if len(list.Paths) != 2 {
		t.Fatalf("want /after (from log) and /before (from checkpoint), got %v", list.Paths)
	}
}

// With a tiny threshold, commit triggers a background checkpoint on its own.
func TestAutomaticCheckpoint(t *testing.T) {
	dir := t.TempDir()
	m := startMasterIn(t, dir)
	t.Cleanup(func() { m.Close() })
	m.mu.Lock()
	m.checkpointEvery = 5
	m.mu.Unlock()

	for i := 0; i < 12; i++ {
		rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f" + string(rune('a'+i))}, nil)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		cp, _ := loadCheckpoint(dir)
		if cp != nil && len(cp.Files) >= 5 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no automatic checkpoint was written")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A half-written record at the end of the log (crash mid-append) is skipped.
func TestTornLogTailIsIgnored(t *testing.T) {
	dir := t.TempDir()
	m := startMasterIn(t, dir)
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/ok"}, nil)
	gen := m.log.gen
	m.Close()

	// Simulate a crash in the middle of an append: half a frame at the end.
	f, _ := os.OpenFile(logPath(dir, gen), os.O_WRONLY|os.O_APPEND, 0o644)
	f.Write([]byte{0, 0, 0, 50, 1, 2})
	f.Close()

	m2 := startMasterIn(t, dir)
	t.Cleanup(func() { m2.Close() })
	m2.mu.RLock()
	_, ok := m2.files["/ok"]
	m2.mu.RUnlock()
	if !ok {
		t.Fatal("records before the torn tail must survive")
	}
}

// A restarted master refuses new leases for one lease period, then allows them.
func TestNoNewLeasesRightAfterRestart(t *testing.T) {
	m := startMasterIn(t, t.TempDir())
	var addrs []common.ServerAddr
	for i := 0; i < 3; i++ {
		a := startFakeChunkServer(t)
		addrs = append(addrs, a)
		heartbeat(t, m, a)
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	req := &rpc.FindLeaseHolderReq{Path: "/f", ChunkIndex: 0}
	var lease rpc.FindLeaseHolderResp
	rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &lease)

	m2 := restart(t, m)
	for _, a := range addrs {
		heartbeat(t, m2, a, rpc.ChunkInfo{Handle: lease.Handle, Version: lease.Version})
	}
	if err := rpc.Call(m2.Addr(), rpc.MethodFindLeaseHolder, req, &rpc.FindLeaseHolderResp{}); err == nil {
		t.Fatal("a fresh master must not grant a lease while an old one may still be live")
	}
	time.Sleep(600 * time.Millisecond)
	for _, a := range addrs {
		heartbeat(t, m2, a, rpc.ChunkInfo{Handle: lease.Handle, Version: lease.Version})
	}
	if err := rpc.Call(m2.Addr(), rpc.MethodFindLeaseHolder, req, &rpc.FindLeaseHolderResp{}); err != nil {
		t.Fatalf("after one lease period leases should work again: %v", err)
	}
}
