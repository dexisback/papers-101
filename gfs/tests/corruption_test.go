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
