package master

import (
	"strings"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func haConfig() common.Config {
	cfg := common.TestConfig()
	cfg.HeartbeatInterval = time.Second
	cfg.LeaseDuration = 500 * time.Millisecond
	return cfg
}

func startShadow(t *testing.T, addr, dir, primary string) *Master {
	t.Helper()
	s, err := NewShadow(haConfig(), addr, dir, primary)
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s
}

// startPair starts a primary that replicates its log to one shadow.
func startPair(t *testing.T) (primary, shadow *Master, shadowDir string) {
	t.Helper()
	primary, err := New(haConfig(), "127.0.0.1:0", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	shadowDir = t.TempDir()
	shadow = startShadow(t, "127.0.0.1:0", shadowDir, primary.Addr())
	primary.ReplicateTo(shadow.Addr())
	go primary.Serve()
	t.Cleanup(func() { primary.Close() })
	return primary, shadow, shadowDir
}

func list(t *testing.T, m *Master) []string {
	t.Helper()
	var resp rpc.ListFilesResp
	if err := rpc.Call(m.Addr(), rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: "/"}, &resp); err != nil {
		t.Fatal(err)
	}
	return resp.Paths
}

func TestShadowFollowsPrimary(t *testing.T) {
	p, s, _ := startPair(t)
	rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/a"}, nil)
	rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/b"}, nil)
	rpc.Call(p.Addr(), rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/b"}, nil)

	// Replication is synchronous: as soon as the primary answered, the shadow has it.
	if got := strings.Join(list(t, s), ","); got != "/a" {
		t.Fatalf("shadow lists %q, want /a", got)
	}
	err := rpc.Call(s.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/x"}, nil)
	if err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("shadow must refuse changes, got %v", err)
	}
}

// A shadow that was down misses records; when it's back, the primary sees the
// gap and sends it the whole state.
func TestShadowCatchesUpAfterRestart(t *testing.T) {
	p, s, dir := startPair(t)
	rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/before"}, nil)
	addr := s.Addr()
	s.Close()

	// With the shadow down, the change happens on the primary but isn't
	// "committed" in the paper's sense, so the caller gets an error.
	if err := rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/during"}, nil); err == nil {
		t.Fatal("a change that couldn't reach the shadow must report an error")
	}

	s2 := startShadow(t, addr, dir, p.Addr())
	rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/after"}, nil)
	if got := strings.Join(list(t, s2), ","); got != "/after,/before,/during" {
		t.Fatalf("restarted shadow lists %q", got)
	}
}

// The shadow's directory is a full copy of the log: a new primary started on
// it has everything, chunk versions included.
func TestNewPrimaryFromShadowLog(t *testing.T) {
	p, s, dir := startPair(t)
	for i := 0; i < 3; i++ {
		heartbeat(t, p, startFakeChunkServer(t))
	}
	rpc.Call(p.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/f"}, nil)
	var lease rpc.FindLeaseHolderResp
	if err := rpc.Call(p.Addr(), rpc.MethodFindLeaseHolder, &rpc.FindLeaseHolderReq{Path: "/f"}, &lease); err != nil {
		t.Fatal(err)
	}
	p.Close()
	s.Close()

	m, err := New(haConfig(), "127.0.0.1:0", dir)
	if err != nil {
		t.Fatal(err)
	}
	go m.Serve()
	t.Cleanup(func() { m.Close() })

	m.mu.RLock()
	f, ok := m.files["/f"]
	c := m.chunks[lease.Handle]
	m.mu.RUnlock()
	if !ok || len(f.chunks) != 1 || c == nil || c.version != lease.Version {
		t.Fatalf("new primary is missing state: file=%v chunk=%v", f, c)
	}
}
