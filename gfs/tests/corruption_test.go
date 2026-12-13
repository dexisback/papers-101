package tests

// Data integrity end to end (paper §5.2): a replica rots on disk, the
// cluster notices, and clients never see the bad bytes.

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

func (c *cluster) locations(t *testing.T, path string, index int64) rpc.GetChunkLocationsResp {
	t.Helper()
	var loc rpc.GetChunkLocationsResp
	req := &rpc.GetChunkLocationsReq{Path: path, ChunkIndex: index}
	if err := rpc.Call(c.master.Addr(), rpc.MethodGetLocations, req, &loc); err != nil {
		t.Fatal(err)
	}
	return loc
}

// corruptReplica flips a byte inside chunk h's file on the server at addr.
func (c *cluster) corruptReplica(t *testing.T, addr common.ServerAddr, h common.ChunkHandle, at int64) {
	t.Helper()
	for i, cs := range c.servers {
		if cs.Addr() != addr {
			continue
		}
		path := filepath.Join(c.dirs[i], fmt.Sprintf("%d.chunk", h))
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		f.ReadAt(b, at)
		b[0] ^= 0xFF
		f.WriteAt(b, at)
		f.Close()
		return
	}
	t.Fatalf("no server %s", addr)
}

func TestCorruptReplicaIsNeverServed(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(300 * 1024)
	c.client.Create("/f")
	if err := c.client.Write("/f", 0, data); err != nil {
		t.Fatal(err)
	}

	loc := c.locations(t, "/f", 0)
	bad := loc.Replicas[0]
	c.corruptReplica(t, bad, loc.Handle, 200*1024)

	// Every read returns the right bytes: when the client happens to pick the
	// bad replica, the checksum fails and it falls back to a good one.
	for i := 0; i < 10; i++ {
		got, err := c.client.ReadFile("/f")
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("read %d: err=%v", i, err)
		}
	}

	// Within a scrub + heartbeat, the master stops listing the bad replica.
	deadline := time.Now().Add(3 * time.Second)
	for {
		loc = c.locations(t, "/f", 0)
		if !slices.Contains(loc.Replicas, bad) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("master still lists corrupt replica %s", bad)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(loc.Replicas) != 2 {
		t.Fatalf("want the 2 good replicas left, got %v", loc.Replicas)
	}
}

// Regression test for the bug the chaos test found. A secondary whose copy is
// corrupt is still alive, so the master used to keep extending the primary's
// lease; every write to the chunk then failed until the writer gave up. Now
// the master lets that lease expire, and the next lease goes to the good
// copies only.
func TestWriteSurvivesCorruptSecondary(t *testing.T) {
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
	c.corruptReplica(t, lease.Secondaries[0], lease.Handle, 10)
	eventually(t, 3*time.Second, "master drops the corrupt copy", func() bool {
		return !slices.Contains(c.locations(t, "/f", 0).Replicas, lease.Secondaries[0])
	})

	// Keep writing: this must get through within the client's retry window.
	if err := c.client.Write("/f", 0, []byte("still writable")); err != nil {
		t.Fatalf("write with a corrupt secondary never recovered: %v", err)
	}
	if got := mustRead(t, c, "/f"); !bytes.HasPrefix(got, []byte("still writable")) {
		t.Fatalf("got %q", got[:14])
	}
}
