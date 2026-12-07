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
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	return common.ServerAddr(srv.Addr())
}

func startMaster(t *testing.T) *Master {
	t.Helper()
	cfg := common.TestConfig()
	cfg.HeartbeatInterval = time.Second
	m, err := New(cfg, "127.0.0.1:0")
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
	var servers []common.ServerAddr
	for i := 0; i < 4; i++ {
		a := startFakeChunkServer(t)
		servers = append(servers, a)
		heartbeat(t, m, a)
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
