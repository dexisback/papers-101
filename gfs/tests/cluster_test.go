package tests

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/chunkserver"
	"github.com/dexisback/papers-101/gfs/internal/client"
	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/master"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type cluster struct {
	cfg       common.Config
	masterDir string   // NEW: where the master's oplog + checkpoint live
	dirs      []string // each chunkserver's data dir, same order as servers
	master    *master.Master
	servers   []*chunkserver.ChunkServer
	client    *client.Client
	shadow    *master.Master // NEW: set by addShadow (ha_test.go)
	shadowDir string         // NEW
}

func startCluster(t *testing.T, n int) *cluster {
	t.Helper()
	cfg := common.TestConfig()
	dir := t.TempDir()                            // NEW
	m, err := master.New(cfg, "127.0.0.1:0", dir) // CHANGED: New takes a dir
	if err != nil {
		t.Fatal(err)
	}
	go m.Serve()
	// CHANGED: close whichever master is current at the end (restartMaster swaps it)
	c := &cluster{cfg: cfg, masterDir: dir, master: m}
	t.Cleanup(func() { c.master.Close() })
	for i := 0; i < n; i++ {
		dir := t.TempDir()
		cs, err := chunkserver.New(cfg, chunkserver.Options{
			Addr:       "127.0.0.1:0",
			MasterAddr: m.Addr(),
			Dir:        dir,
			Rack:       fmt.Sprintf("rack%d", i),
		})
		if err != nil {
			t.Fatal(err)
		}
		go cs.Serve()
		t.Cleanup(func() { cs.Close() })
		c.servers = append(c.servers, cs)
		c.dirs = append(c.dirs, dir)
	}

	deadline := time.Now().Add(5 * time.Second)
	for m.LiveServers() < n {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d chunkservers registered", m.LiveServers(), n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.client = client.New(cfg, m.Addr())
	return c
}

func (c *cluster) startServer(t *testing.T, addr, dir, rack string) *chunkserver.ChunkServer {
	t.Helper()
	opts := chunkserver.Options{Addr: addr, MasterAddr: c.master.Addr(), Dir: dir, Rack: rack}
	if c.shadow != nil { // NEW: heartbeat to the shadow too
		opts.Shadows = []string{c.shadow.Addr()}
	}
	cs, err := chunkserver.New(c.cfg, opts) // CHANGED: options built above
	if err != nil {
		t.Fatal(err)
	}
	go cs.Serve()
	t.Cleanup(func() { cs.Close() })
	return cs
}

// NEW (start): restartMaster simulates a master crash + restart. The new
// master listens on the SAME address, so chunkservers and the client keep
// talking to it without being told anything.
func (c *cluster) restartMaster(t *testing.T) {
	t.Helper()
	addr := c.master.Addr()
	c.master.Close()
	m, err := master.New(c.cfg, addr, c.masterDir)
	if err != nil {
		t.Fatal(err)
	}
	go m.Serve()
	c.master = m

	deadline := time.Now().Add(5 * time.Second)
	for m.LiveServers() < len(c.servers) {
		if time.Now().After(deadline) {
			t.Fatal("chunkservers did not re-register with the new master")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// NEW (end)

func (c *cluster) server(addr common.ServerAddr) *chunkserver.ChunkServer {
	for _, cs := range c.servers {
		if cs.Addr() == addr {
			return cs
		}
	}
	return nil
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(1)).Read(b)
	return b
}

func TestWriteReadRoundTrip(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(300 * 1024)

	if err := c.client.Create("/f"); err != nil {
		t.Fatal(err)
	}
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}

	got, err := c.client.ReadFile("/f")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("read back %d bytes, differs from the %d written", len(got), len(data))
	}

	part, err := c.client.Read("/f", 1000, 5000)
	if err != nil || !bytes.Equal(part, data[1000:6000]) {
		t.Fatalf("partial read wrong: err=%v len=%d", err, len(part))
	}
}

func TestFileSpanningChunks(t *testing.T) {
	c := startCluster(t, 3)
	size := int(c.cfg.ChunkSize)*2 + 400*1024
	data := randomBytes(size)

	c.client.Create("/big")
	if err := c.client.Write("/big", 0, data); err != nil {
		t.Fatal(err)
	}

	got, err := c.client.ReadFile("/big")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("whole-file read failed: err=%v len=%d want %d", err, len(got), size)
	}

	edge := c.cfg.ChunkSize - 100
	part, err := c.client.Read("/big", edge, 300)
	if err != nil || !bytes.Equal(part, data[edge:edge+300]) {
		t.Fatalf("read across a chunk boundary failed: err=%v", err)
	}

	tail, err := c.client.Read("/big", int64(size)-50, 1000)
	if err != nil || !bytes.Equal(tail, data[size-50:]) {
		t.Fatalf("read past EOF should return what exists: err=%v len=%d", err, len(tail))
	}
}

func TestOverwrite(t *testing.T) {
	c := startCluster(t, 3)
	c.client.Create("/f")
	c.client.Write("/f", 0, []byte("aaaaaaaaaa"))
	c.client.Write("/f", 3, []byte("XYZ"))

	got, _ := c.client.ReadFile("/f")
	if string(got) != "aaaXYZaaaa" {
		t.Fatalf("got %q", got)
	}
}

func TestEveryReplicaHoldsTheData(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(200 * 1024)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}

	var loc rpc.GetChunkLocationsResp
	req := &rpc.GetChunkLocationsReq{Path: "/f", ChunkIndex: 0}
	if err := rpc.Call(c.master.Addr(), rpc.MethodGetLocations, req, &loc); err != nil {
		t.Fatal(err)
	}
	if len(loc.Replicas) != 3 {
		t.Fatalf("want 3 replicas, got %v", loc.Replicas)
	}
	for _, addr := range loc.Replicas {
		var resp rpc.ReadChunkResp
		read := &rpc.ReadChunkReq{Handle: loc.Handle, Length: int64(len(data))}
		if err := rpc.Call(string(addr), rpc.MethodReadChunk, read, &resp); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(resp.Data, data) {
			t.Fatalf("replica %s differs", addr)
		}
	}
}

func TestReadSurvivesDeadReplica(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(100 * 1024)
	c.client.Create("/f")
	c.client.Write("/f", 0, data)

	c.servers[0].Close()
	for i := 0; i < 5; i++ {
		got, err := c.client.ReadFile("/f")
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("read %d failed: err=%v", i, err)
		}
	}
}

func TestWriteSurvivesDeadPrimary(t *testing.T) {
	c := startCluster(t, 3)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, randomBytes(100*1024)); err != nil {
		t.Fatal(err)
	}

	var lease rpc.FindLeaseHolderResp
	req := &rpc.FindLeaseHolderReq{Path: "/f", ChunkIndex: 0}
	if err := rpc.Call(c.master.Addr(), rpc.MethodFindLeaseHolder, req, &lease); err != nil {
		t.Fatal(err)
	}
	c.server(lease.Primary).Close()

	fresh := bytes.Repeat([]byte("new"), 30*1024)
	if err := c.client.Write("/f", 0, fresh); err != nil {
		t.Fatalf("write should succeed once a new primary takes over: %v", err)
	}
	got, err := c.client.Read("/f", 0, int64(len(fresh)))
	if err != nil || !bytes.Equal(got, fresh) {
		t.Fatalf("read after failover wrong: err=%v", err)
	}
}

// NEW (start): everything below is new
func TestMasterRestart(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(int(c.cfg.ChunkSize) + 200*1024) // spans two chunks
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}

	c.restartMaster(t)

	// Metadata came back from the oplog, locations from heartbeats.
	got, err := c.client.ReadFile("/f")
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read after master restart: err=%v len=%d", err, len(got))
	}
	// Writes work too, once the lease grace period has passed (the client retries).
	if err := c.client.Write("/f", 0, []byte("after")); err != nil {
		t.Fatalf("write after master restart: %v", err)
	}
	head, _ := c.client.Read("/f", 0, 5)
	if string(head) != "after" {
		t.Fatalf("got %q", head)
	}
}

// eventually polls cond until it's true, failing the test with msg after d.
func eventually(t *testing.T, d time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", msg)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
