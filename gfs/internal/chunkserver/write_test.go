package chunkserver

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func startCluster(t *testing.T, n int) []*ChunkServer {
	t.Helper()
	fm := startFakeMaster(t)
	var servers []*ChunkServer
	for i := 0; i < n; i++ {
		servers = append(servers, startChunkServer(t, fm, t.TempDir()))
	}
	return servers
}

// setupChunk plays the master: create the chunk everywhere, bump the version on
// the secondaries, and give servers[0] the lease.
func setupChunk(t *testing.T, servers []*ChunkServer, h common.ChunkHandle, lease time.Duration) {
	t.Helper()
	var secondaries []common.ServerAddr
	for _, cs := range servers {
		req := &rpc.CreateChunkReq{Handle: h, Version: 1}
		if err := rpc.Call(string(cs.Addr()), rpc.MethodCreateChunk, req, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, cs := range servers[1:] {
		secondaries = append(secondaries, cs.Addr())
		req := &rpc.UpdateVersionReq{Handle: h, Version: 2}
		if err := rpc.Call(string(cs.Addr()), rpc.MethodUpdateVersion, req, nil); err != nil {
			t.Fatal(err)
		}
	}
	grant := &rpc.GrantLeaseReq{Handle: h, Version: 2, Duration: lease, Secondaries: secondaries}
	if err := rpc.Call(string(servers[0].Addr()), rpc.MethodGrantLease, grant, nil); err != nil {
		t.Fatal(err)
	}
}

func push(t *testing.T, servers []*ChunkServer, id string, data []byte) {
	t.Helper()
	var chain []common.ServerAddr
	for _, cs := range servers[1:] {
		chain = append(chain, cs.Addr())
	}
	req := &rpc.PushDataReq{DataID: id, Data: data, Forward: chain}
	if err := rpc.Call(string(servers[0].Addr()), rpc.MethodPushData, req, nil); err != nil {
		t.Fatal(err)
	}
}

func write(primary *ChunkServer, h common.ChunkHandle, id string, off int64) error {
	req := &rpc.WriteChunkReq{Handle: h, DataID: id, Offset: off}
	return rpc.Call(string(primary.Addr()), rpc.MethodWriteChunk, req, nil)
}

func readAll(t *testing.T, cs *ChunkServer, h common.ChunkHandle) []byte {
	t.Helper()
	var resp rpc.ReadChunkResp
	req := &rpc.ReadChunkReq{Handle: h, Length: 1 << 20}
	if err := rpc.Call(string(cs.Addr()), rpc.MethodReadChunk, req, &resp); err != nil {
		t.Fatal(err)
	}
	return resp.Data
}

func TestReplicatedWrite(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 5*time.Second)

	push(t, servers, "a", []byte("hello"))
	if err := write(servers[0], 1, "a", 0); err != nil {
		t.Fatal(err)
	}
	push(t, servers, "b", []byte("world"))
	if err := write(servers[0], 1, "b", 5); err != nil {
		t.Fatal(err)
	}

	for i, cs := range servers {
		if got := readAll(t, cs, 1); string(got) != "helloworld" {
			t.Fatalf("replica %d has %q", i, got)
		}
	}
}

func TestConcurrentWritesStayConsistent(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 10*time.Second)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("w%d", i)
			data := bytes.Repeat([]byte{byte('a' + i)}, 100)
			var chain []common.ServerAddr
			for _, cs := range servers[1:] {
				chain = append(chain, cs.Addr())
			}
			push := &rpc.PushDataReq{DataID: id, Data: data, Forward: chain}
			if err := rpc.Call(string(servers[0].Addr()), rpc.MethodPushData, push, nil); err != nil {
				errs <- err
				return
			}
			errs <- write(servers[0], 1, id, int64(i*37))
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	want := readAll(t, servers[0], 1)
	if len(want) == 0 {
		t.Fatal("nothing written")
	}
	for i, cs := range servers[1:] {
		if got := readAll(t, cs, 1); !bytes.Equal(got, want) {
			t.Fatalf("replica %d differs from the primary", i+1)
		}
	}
}

func TestWriteRules(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 300*time.Millisecond)

	push(t, servers, "x", []byte("data"))
	if err := write(servers[1], 1, "x", 0); err == nil {
		t.Fatal("a secondary must refuse to order a write")
	}
	if err := write(servers[0], 1, "missing", 0); err == nil {
		t.Fatal("write without pushed data should fail")
	}
	if err := write(servers[0], 1, "x", 1<<20); err == nil {
		t.Fatal("write past the chunk end should fail")
	}

	time.Sleep(400 * time.Millisecond)
	if err := write(servers[0], 1, "x", 0); err == nil {
		t.Fatal("write after the lease expired should fail")
	}
}

func TestSecondaryFailureIsReported(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 5*time.Second)

	push(t, servers, "x", []byte("data"))
	servers[2].Close()
	if err := write(servers[0], 1, "x", 0); err == nil {
		t.Fatal("write should report the dead secondary")
	}
}
