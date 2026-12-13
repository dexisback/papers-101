package master

import (
	"testing"

	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func status(t *testing.T, m *Master) rpc.StatusResp {
	t.Helper()
	var st rpc.StatusResp
	if err := rpc.Call(m.Addr(), rpc.MethodStatus, &rpc.Empty{}, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestStatusReportsCluster(t *testing.T) {
	m := startMaster(t)
	for i := 0; i < 3; i++ {
		heartbeat(t, m, startFakeChunkServer(t))
	}
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/a"}, nil)
	rpc.Call(m.Addr(), rpc.MethodCreateFile, &rpc.CreateFileReq{Path: "/b"}, nil)
	if _, err := m.allocateChunk("/a", 0); err != nil {
		t.Fatal(err)
	}
	rpc.Call(m.Addr(), rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: "/b"}, nil)

	st := status(t, m)
	if st.Shadow || st.Files != 1 || st.Deleted != 1 || st.Chunks != 1 || len(st.Servers) != 3 {
		t.Fatalf("status = %+v", st)
	}
	for _, s := range st.Servers {
		if !s.Alive {
			t.Fatalf("server %s should be alive", s.Addr)
		}
	}
	// The fake servers never report the chunk in a heartbeat, but the master
	// recorded the 3 copies it created: nothing is under-replicated yet.
	if st.UnderReplicated != 0 || st.Lost != 0 {
		t.Fatalf("chunk health = %+v", st)
	}
}
