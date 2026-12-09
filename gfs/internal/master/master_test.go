package master

import (
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func startFakeChunkServer(t *testing.T) common.ServerAddr {
	t.Helper()
	srv, err := rpc.NewServer("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc.Handle(srv, rpc.MethodCreateChunk, func(*rpc.CreateChunkReq) (*rpc.Empty, error) { return nil, nil })
	rpc.Handle(srv, rpc.MethodUpdateVersion, func(*rpc.UpdateVersionReq) (*rpc.Empty, error) { return nil, nil })
	rpc.Handle(srv, rpc.MethodGrantLease, func(*rpc.GrantLeaseReq) (*rpc.Empty, error) { return nil, nil })
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	return common.ServerAddr(srv.Addr())
}

func startMaster(t *testing.T) *Master {
	t.Helper()
	cfg := common.TestConfig()
	cfg.HeartbeatInterval = time.Second
	cfg.LeaseDuration = 500 * time.Millisecond
	m, err := New(cfg, "127.0.0.1:0", t.TempDir()) // CHANGED: New takes a metadata dir
	if err != nil {
		t.Fatal(err)
	}
	go m.Serve()
	t.Cleanup(func() { m.Close() })
	return m
}

func heartbeat(t *testing.T, m *Master, addr common.ServerAddr, chunks ...rpc.ChunkInfo) {
	t.Helper()
	req := &rpc.HeartbeatReq{Addr: addr, FreeBytes: 1 << 30, Chunks: chunks}
	if err := rpc.Call(m.Addr(), rpc.MethodHeartbeat, req, &rpc.HeartbeatResp{}); err != nil {
		t.Fatal(err)
	}
}

func TestNamespace(t *testing.T) {
	m := startMaster(t)
	call := func(method string, req, resp any) error { return rpc.Call(m.Addr(), method, req, resp) }

	if err := call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/a"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/a"}, nil); err == nil {
		t.Fatal("duplicate create should fail")
	}
	if err := call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "bad"}, nil); err == nil {
		t.Fatal("relative path should fail")
	}
	call(rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/dir/b"}, nil)

	var list rpc.ListFilesResp
	call(rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: "/dir/"}, &list)
	if len(list.Paths) != 1 || list.Paths[0] != "/dir/b" {
		t.Fatalf("list = %v", list.Paths)
	}

	if err := call(rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/a"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := call(rpc.MethodGetFileInfo, &rpc.GetFileInfoReq{Path: "/a"}, &rpc.GetFileInfoResp{}); err == nil {
		t.Fatal("deleted file should be gone")
	}
}

func TestAllocateAndLocations(t *testing.T) {
	m := startMaster(t)
	for i := 0; i < 4; i++ {
		heartbeat(t, m, startFakeChunkServer(t))
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)

	h, err := m.allocateChunk("/f", 0)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := m.allocateChunk("/f", 0); again != h {
		t.Fatal("allocating the same index twice must return the same chunk")
	}
	if _, err := m.allocateChunk("/f", 5); err == nil {
		t.Fatal("skipping an index should fail")
	}

	var loc rpc.GetChunkLocationsResp
	req := &rpc.GetChunkLocationsReq{Path: "/f", ChunkIndex: 0}
	if err := rpc.Call(m.Addr(), rpc.MethodGetLocations, req, &loc); err != nil {
		t.Fatal(err)
	}
	if loc.Handle != h || len(loc.Replicas) != 3 || loc.Version != initialVersion {
		t.Fatalf("locations = %+v", loc)
	}

	holder := loc.Replicas[0]
	heartbeat(t, m, holder, rpc.ChunkInfo{Handle: h, Version: initialVersion})
	heartbeat(t, m, holder)
	rpc.Call(m.Addr(), rpc.MethodGetLocations, req, &loc)
	if len(loc.Replicas) != 2 {
		t.Fatalf("a server that stops reporting a chunk should lose it, got %v", loc.Replicas)
	}
}

func TestFindLeaseHolder(t *testing.T) {
	m := startMaster(t)
	for i := 0; i < 3; i++ {
		heartbeat(t, m, startFakeChunkServer(t))
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	req := &rpc.FindLeaseHolderReq{Path: "/f", ChunkIndex: 0}

	var first rpc.FindLeaseHolderResp
	if err := rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &first); err != nil {
		t.Fatal(err)
	}
	if first.Primary == "" || len(first.Secondaries) != 2 || first.Version != initialVersion+1 {
		t.Fatalf("first grant = %+v", first)
	}

	var again rpc.FindLeaseHolderResp
	rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &again)
	if again.Primary != first.Primary || again.Version != first.Version {
		t.Fatalf("a valid lease must be reused: %+v then %+v", first, again)
	}

	time.Sleep(600 * time.Millisecond)
	var renewed rpc.FindLeaseHolderResp
	rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &renewed)
	if renewed.Version != first.Version+1 {
		t.Fatalf("a new lease must bump the version: %d then %d", first.Version, renewed.Version)
	}

	var skip rpc.FindLeaseHolderResp
	if err := rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, &rpc.FindLeaseHolderReq{Path: "/f", ChunkIndex: 5}, &skip); err == nil {
		t.Fatal("skipping past the end of the file should fail")
	}
}

func TestLeaseExtension(t *testing.T) {
	m := startMaster(t)
	for i := 0; i < 3; i++ {
		heartbeat(t, m, startFakeChunkServer(t))
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	req := &rpc.FindLeaseHolderReq{Path: "/f", ChunkIndex: 0}
	var first rpc.FindLeaseHolderResp
	rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &first)

	time.Sleep(300 * time.Millisecond)
	hb := &rpc.HeartbeatReq{Addr: first.Primary, FreeBytes: 1 << 30, ExtendLease: []common.ChunkHandle{first.Handle}}
	var resp rpc.HeartbeatResp
	if err := rpc.Call(m.Addr(), rpc.MethodHeartbeat, hb, &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.LeaseExtended) != 1 {
		t.Fatalf("lease was not extended: %+v", resp)
	}

	time.Sleep(300 * time.Millisecond)
	var later rpc.FindLeaseHolderResp
	rpc.Call(m.Addr(), rpc.MethodFindLeaseHolder, req, &later)
	if later.Version != first.Version {
		t.Fatalf("an extended lease must not bump the version: %d then %d", first.Version, later.Version)
	}
}

func TestMasterAdoptsHigherVersion(t *testing.T) {
	m := startMaster(t)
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

	heartbeat(t, m, addrs[0], rpc.ChunkInfo{Handle: h, Version: 9})
	m.mu.RLock()
	got := m.chunks[h].version
	m.mu.RUnlock()
	if got != 9 {
		t.Fatalf("master kept version %d", got)
	}
}
