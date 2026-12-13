package tests

// Chunkservers carrying out the master's heartbeat orders (paper §4.3, §4.4):
// Clone brings a chunk back to 3 replicas, Delete removes chunks from disk.

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

// readReplica reads a whole chunk straight from one chunkserver.
func readReplica(t *testing.T, addr common.ServerAddr, h common.ChunkHandle, n int) []byte {
	t.Helper()
	var resp rpc.ReadChunkResp
	req := &rpc.ReadChunkReq{Handle: h, Offset: 0, Length: int64(n)}
	if err := rpc.Call(string(addr), rpc.MethodReadChunk, req, &resp); err != nil {
		t.Fatalf("read chunk %d from %s: %v", h, addr, err)
	}
	return resp.Data
}

// A replica's server dies: the master clones the chunk to the spare server.
func TestDeadReplicaIsReplaced(t *testing.T) {
	c := startCluster(t, 4)
	data := randomBytes(200 * 1024)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}
	loc := c.locations(t, "/f", 0)
	dead := loc.Replicas[0]
	c.server(dead).Close()

	eventually(t, 10*time.Second, "chunk back to 3 live replicas", func() bool {
		loc = c.locations(t, "/f", 0)
		return len(loc.Replicas) == 3 && !slices.Contains(loc.Replicas, dead)
	})
	for _, addr := range loc.Replicas {
		if !bytes.Equal(readReplica(t, addr, loc.Handle, len(data)), data) {
			t.Fatalf("replica %s has the wrong bytes", addr)
		}
	}
}

// A corrupt replica is deleted and replaced with a good copy.
func TestCorruptReplicaIsHealed(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(200 * 1024)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}
	loc := c.locations(t, "/f", 0)
	c.corruptReplica(t, loc.Replicas[0], loc.Handle, 100*1024)

	// The scrubber finds it, the master drops it, the server deletes its copy,
	// and with only 3 servers the fresh clone lands back on that same server.
	eventually(t, 10*time.Second, "3 good replicas again", func() bool {
		loc = c.locations(t, "/f", 0)
		if len(loc.Replicas) != 3 {
			return false
		}
		for _, addr := range loc.Replicas {
			var resp rpc.ReadChunkResp
			req := &rpc.ReadChunkReq{Handle: loc.Handle, Offset: 0, Length: int64(len(data))}
			if rpc.Call(string(addr), rpc.MethodReadChunk, req, &resp) != nil || !bytes.Equal(resp.Data, data) {
				return false
			}
		}
		return true
	})
}

// After GC removes a deleted file, its chunk files disappear from every disk.
func TestGarbageIsRemovedFromDisk(t *testing.T) {
	c := startCluster(t, 3)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, randomBytes(100*1024)); err != nil {
		t.Fatal(err)
	}
	h := c.locations(t, "/f", 0).Handle
	if err := c.client.Delete("/f"); err != nil {
		t.Fatal(err)
	}

	onDisk := func() bool {
		for _, dir := range c.dirs {
			if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%d.chunk", h))); err == nil {
				return true
			}
		}
		return false
	}
	if !onDisk() {
		t.Fatal("a deleted file's chunks must stay until GC runs")
	}
	eventually(t, c.cfg.GCRetention+10*time.Second, "chunk files removed", func() bool { return !onDisk() })
}

func replicaHolds(addr common.ServerAddr, h common.ChunkHandle, want []byte) bool {
	var resp rpc.ReadChunkResp
	req := &rpc.ReadChunkReq{Handle: h, Offset: 0, Length: int64(len(want))}
	return rpc.Call(string(addr), rpc.MethodReadChunk, req, &resp) == nil && bytes.Equal(resp.Data, want)
}

// Until GC runs, a deleted file can be renamed back, data and all.
func TestUndeleteBringsFileBack(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(150 * 1024)
	c.client.Create("/oops")
	if err := c.client.Write("/oops", 0, data); err != nil {
		t.Fatal(err)
	}
	c.client.Delete("/oops")

	hidden, _ := c.client.List("/.deleted/")
	if len(hidden) != 1 {
		t.Fatalf("hidden files: %v", hidden)
	}
	if err := c.client.Undelete(hidden[0]); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, c, "/oops"), data) {
		t.Fatal("undeleted file lost its data")
	}
	// It's a normal file again, so GC must leave it alone.
	time.Sleep(c.cfg.GCRetention + time.Second)
	if !bytes.Equal(mustRead(t, c, "/oops"), data) {
		t.Fatal("GC removed an undeleted file")
	}
}

// A "hot" file can ask for more copies, and later fewer.
func TestPerFileReplication(t *testing.T) {
	c := startCluster(t, 5)
	data := randomBytes(100 * 1024)
	c.client.Create("/hot")
	if err := c.client.Write("/hot", 0, data); err != nil {
		t.Fatal(err)
	}
	copies := func() int { return len(c.locations(t, "/hot", 0).Replicas) }

	if err := c.client.SetReplication("/hot", 5); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, "5 copies of the hot file", func() bool { return copies() == 5 })

	if err := c.client.SetReplication("/hot", 2); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, "back down to 2 copies", func() bool { return copies() == 2 })

	loc := c.locations(t, "/hot", 0)
	for _, addr := range loc.Replicas {
		if !replicaHolds(addr, loc.Handle, data) {
			t.Fatalf("replica %s doesn't hold the data", addr)
		}
	}
}
