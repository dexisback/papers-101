package chunkserver

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type fakeMaster struct {
	addr string
	mu   sync.Mutex
	last rpc.HeartbeatReq
}

func startFakeMaster(t *testing.T) *fakeMaster {
	t.Helper()
	srv, err := rpc.NewServer("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fm := &fakeMaster{addr: srv.Addr()}
	rpc.Handle(srv, rpc.MethodHeartbeat, func(req *rpc.HeartbeatReq) (*rpc.HeartbeatResp, error) {
		fm.mu.Lock()
		fm.last = *req
		fm.mu.Unlock()
		return &rpc.HeartbeatResp{}, nil
	})
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	return fm
}

func (fm *fakeMaster) lastChunks() []rpc.ChunkInfo {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	return fm.last.Chunks
}

func startChunkServer(t *testing.T, fm *fakeMaster, dir string) *ChunkServer {
	t.Helper()
	cs, err := New(common.TestConfig(), Options{Addr: "127.0.0.1:0", MasterAddr: fm.addr, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	go cs.Serve()
	t.Cleanup(func() { cs.Close() })
	return cs
}

func TestCreateWriteRead(t *testing.T) {
	fm := startFakeMaster(t)
	cs := startChunkServer(t, fm, t.TempDir())
	addr := string(cs.Addr())

	if err := rpc.Call(addr, rpc.MethodCreateChunk, &rpc.CreateChunkReq{Handle: 7, Version: 1}, nil); err != nil {
		t.Fatal(err)
	}
	if err := cs.store.writeAt(7, 10, []byte("hello")); err != nil {
		t.Fatal(err)
	}

	var resp rpc.ReadChunkResp
	if err := rpc.Call(addr, rpc.MethodReadChunk, &rpc.ReadChunkReq{Handle: 7, Offset: 8, Length: 100}, &resp); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resp.Data, []byte("\x00\x00hello")) {
		t.Fatalf("read %q", resp.Data)
	}

	var empty rpc.ReadChunkResp
	rpc.Call(addr, rpc.MethodReadChunk, &rpc.ReadChunkReq{Handle: 7, Offset: 15, Length: 10}, &empty)
	if len(empty.Data) != 0 {
		t.Fatalf("read past end returned %q", empty.Data)
	}
	if err := rpc.Call(addr, rpc.MethodReadChunk, &rpc.ReadChunkReq{Handle: 99, Length: 1}, &empty); err == nil {
		t.Fatal("reading a missing chunk should fail")
	}
}

func TestHeartbeatReportsChunks(t *testing.T) {
	fm := startFakeMaster(t)
	cs := startChunkServer(t, fm, t.TempDir())
	rpc.Call(string(cs.Addr()), rpc.MethodCreateChunk, &rpc.CreateChunkReq{Handle: 3, Version: 2}, nil)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c := fm.lastChunks(); len(c) == 1 && c[0].Handle == 3 && c[0].Version == 2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("heartbeat never reported the chunk: %+v", fm.lastChunks())
}

func TestStoreSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := openStore(dir, testBlock)
	if err != nil {
		t.Fatal(err)
	}
	s.create(5, 3)
	s.writeAt(5, 0, []byte("abc"))
	s.setVersion(5, 4)

	s2, err := openStore(dir, testBlock)
	if err != nil {
		t.Fatal(err)
	}
	v, ok := s2.version(5)
	data, _ := s2.read(5, 0, 10)
	if !ok || v != 4 || string(data) != "abc" {
		t.Fatalf("after restart: version=%d ok=%v data=%q", v, ok, data)
	}

	s2.remove(5)
	if s2.has(5) {
		t.Fatal("chunk should be gone")
	}
}
