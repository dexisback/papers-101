package tests

// Snapshots end to end (paper §3.4).

import (
	"bytes"
	"testing"
	"time"
)

func mustRead(t *testing.T, c *cluster, path string) []byte {
	t.Helper()
	data, err := c.client.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

// After a snapshot both trees read the same; writing one doesn't touch the
// other; chunks nobody wrote stay shared.
func TestSnapshotIsCopyOnWrite(t *testing.T) {
	c := startCluster(t, 3)
	a := randomBytes(int(c.cfg.ChunkSize) + 100*1024) // 2 chunks
	b := []byte("file b")
	c.client.Create("/home/user/a")
	c.client.Create("/home/user/b")
	c.client.Write("/home/user/a", 0, a)
	c.client.Write("/home/user/b", 0, b)

	// Leases from the writes above are still live: the snapshot must revoke them.
	if err := c.client.Snapshot("/home/user", "/save/user"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, c, "/save/user/a"), a) || !bytes.Equal(mustRead(t, c, "/save/user/b"), b) {
		t.Fatal("snapshot doesn't match the source")
	}
	before0 := c.locations(t, "/home/user/a", 0).Handle
	if c.locations(t, "/save/user/a", 0).Handle != before0 {
		t.Fatal("right after a snapshot both files share the same chunks")
	}

	// Write chunk 0 of the original: it gets a private copy first.
	if err := c.client.Write("/home/user/a", 0, []byte("CHANGED")); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(mustRead(t, c, "/home/user/a"), []byte("CHANGED")) {
		t.Fatal("the write must be visible in the original")
	}
	if !bytes.Equal(mustRead(t, c, "/save/user/a"), a) {
		t.Fatal("the snapshot must not see writes made after it")
	}
	if c.locations(t, "/home/user/a", 0).Handle == before0 {
		t.Fatal("the written chunk should now be a new copy")
	}
	if c.locations(t, "/home/user/a", 1).Handle != c.locations(t, "/save/user/a", 1).Handle {
		t.Fatal("chunk 1 was never written; it should still be shared")
	}

	// Writing the snapshot side works the same way.
	if _, err := c.client.Append("/save/user/b", []byte(" + more")); err != nil {
		t.Fatal(err)
	}
	if string(mustRead(t, c, "/home/user/b")) != "file b" || string(mustRead(t, c, "/save/user/b")) != "file b + more" {
		t.Fatal("append to the snapshot leaked into the original")
	}
}

func TestSnapshotRules(t *testing.T) {
	c := startCluster(t, 3)
	c.client.Create("/d/f")
	c.client.Create("/taken")
	if err := c.client.Snapshot("/nope", "/x"); err == nil {
		t.Fatal("snapshot of a missing path must fail")
	}
	if err := c.client.Snapshot("/d", "/d/inside"); err == nil {
		t.Fatal("snapshot into itself must fail")
	}
	if err := c.client.Snapshot("/d/f", "/taken"); err == nil {
		t.Fatal("snapshot must not overwrite an existing file")
	}
}

// Deleting the original and letting GC run must not hurt the snapshot: its
// chunks are still referenced.
func TestSnapshotSurvivesSourceDeletion(t *testing.T) {
	c := startCluster(t, 3)
	data := randomBytes(300 * 1024)
	c.client.Create("/src")
	c.client.Write("/src", 0, data)
	if err := c.client.Snapshot("/src", "/copy"); err != nil {
		t.Fatal(err)
	}
	c.client.Delete("/src")
	time.Sleep(c.cfg.GCRetention + time.Second) // GC removes /src for good
	eventually(t, 5*time.Second, "hidden /src is gone", func() bool {
		h, _ := c.client.List("/.deleted/")
		return len(h) == 0
	})
	if !bytes.Equal(mustRead(t, c, "/copy"), data) {
		t.Fatal("snapshot lost data when the source was deleted")
	}
}

// Snapshot metadata and reference counts survive a master restart: writing a
// shared chunk afterwards still copies it first.
func TestSnapshotSurvivesMasterRestart(t *testing.T) {
	c := startCluster(t, 3)
	c.client.Create("/f")
	c.client.Write("/f", 0, []byte("original"))
	if err := c.client.Snapshot("/f", "/g"); err != nil {
		t.Fatal(err)
	}
	c.master.Checkpoint() // refs must be rebuilt from a checkpoint too

	c.restartMaster(t)
	if err := c.client.Write("/f", 0, []byte("EDITED!!")); err != nil {
		t.Fatal(err)
	}
	if string(mustRead(t, c, "/f")) != "EDITED!!" || string(mustRead(t, c, "/g")) != "original" {
		t.Fatalf("after restart: /f=%q /g=%q", mustRead(t, c, "/f"), mustRead(t, c, "/g"))
	}
}
