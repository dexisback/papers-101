package master

import (
	"slices"
	"testing"
	"time"
)

func TestAncestors(t *testing.T) {
	if got := ancestors("/a/b/c"); !slices.Equal(got, []string{"/a", "/a/b"}) {
		t.Fatalf("ancestors = %v", got)
	}
	if got := ancestors("/a"); len(got) != 0 {
		t.Fatalf("a top-level file has no ancestors, got %v", got)
	}
}

// blocked reports whether fn is still running after a short wait.
func blocked(fn func()) (done chan struct{}, isBlocked bool) {
	done = make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
		return done, false
	case <-time.After(100 * time.Millisecond):
		return done, true
	}
}

// The paper's example: snapshotting /home/user (write lock on it) must stop
// creating /home/user/foo (read lock on /home/user) until it's done.
func TestSnapshotLockBlocksCreateInside(t *testing.T) {
	n := newNSLocks()
	unlock := n.lock([]string{"/home"}, []string{"/home/user"})

	done, isBlocked := blocked(func() { n.lockForChange("/home/user/foo")() })
	if !isBlocked {
		t.Fatal("create inside a directory being snapshotted must wait")
	}
	unlock()
	<-done
}

// Two creates in the same directory only share READ locks on it, so they
// don't wait for each other.
func TestCreatesInSameDirRunTogether(t *testing.T) {
	n := newNSLocks()
	unlock := n.lockForChange("/home/user/a")
	defer unlock()

	if _, isBlocked := blocked(func() { n.lockForChange("/home/user/b")() }); isBlocked {
		t.Fatal("creating /home/user/b must not wait for /home/user/a")
	}
}

func TestLocksAreCleanedUp(t *testing.T) {
	n := newNSLocks()
	n.lockForChange("/x/y/z")()
	if len(n.locks) != 0 {
		t.Fatalf("unused locks should be deleted, have %d", len(n.locks))
	}
}
