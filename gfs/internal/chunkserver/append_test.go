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

func appendTo(t *testing.T, servers []*ChunkServer, h common.ChunkHandle, id string, data []byte) rpc.AppendChunkResp {
	t.Helper()
	push(t, servers, id, data)
	var resp rpc.AppendChunkResp
	req := &rpc.AppendChunkReq{Handle: h, DataID: id}
	if err := rpc.Call(string(servers[0].Addr()), rpc.MethodAppendChunk, req, &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

// The primary picks consecutive offsets; every replica ends up identical.
func TestAppendPicksOffsets(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 5*time.Second)

	a := appendTo(t, servers, 1, "a", []byte("first-"))
	b := appendTo(t, servers, 1, "b", []byte("second"))
	if a.Offset != 0 || b.Offset != 6 || a.ChunkFull || b.ChunkFull {
		t.Fatalf("offsets %+v %+v", a, b)
	}
	for i, cs := range servers {
		if got := readAll(t, cs, 1); string(got) != "first-second" {
			t.Fatalf("replica %d has %q", i, got)
		}
	}
}

// A record that doesn't fit pads the chunk to its end on every replica.
func TestAppendPadsFullChunk(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 5*time.Second)
	size := common.TestConfig().ChunkSize
	quarter := size / 4

	// Three quarter-size records fill 3/4 of the chunk...
	for i := 0; i < 3; i++ {
		appendTo(t, servers, 1, fmt.Sprintf("q%d", i), bytes.Repeat([]byte{'x'}, int(quarter)))
	}
	// ...a small one fits in the last quarter...
	appendTo(t, servers, 1, "small", []byte("tail"))
	// ...and the next full quarter no longer does.
	resp := appendTo(t, servers, 1, "big", bytes.Repeat([]byte{'y'}, int(quarter)))
	if !resp.ChunkFull {
		t.Fatal("expected ChunkFull")
	}
	for i, cs := range servers {
		got := readAll(t, cs, 1)
		if int64(len(got)) != size {
			t.Fatalf("replica %d is %d bytes, want padded to %d", i, len(got), size)
		}
		if bytes.Contains(got, []byte("y")) {
			t.Fatalf("replica %d contains part of the rejected record", i)
		}
	}
}

func TestAppendTooBig(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 5*time.Second)
	big := make([]byte, common.TestConfig().MaxAppendSize()+1)
	push(t, servers, "big", big)
	req := &rpc.AppendChunkReq{Handle: 1, DataID: "big"}
	if err := rpc.Call(string(servers[0].Addr()), rpc.MethodAppendChunk, req, &rpc.AppendChunkResp{}); err == nil {
		t.Fatal("records over 1/4 chunk must be rejected")
	}
}

// Many concurrent appenders: no two records overlap, all replicas agree.
func TestConcurrentAppends(t *testing.T) {
	servers := startCluster(t, 3)
	setupChunk(t, servers, 1, 10*time.Second)

	const n = 30
	offsets := make([]int64, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// No t.Fatal inside goroutines (it must run on the test's own
			// goroutine), so this calls rpc directly and uses t.Error.
			id := fmt.Sprintf("r%d", i)
			var chain []common.ServerAddr
			for _, cs := range servers[1:] {
				chain = append(chain, cs.Addr())
			}
			data := bytes.Repeat([]byte{byte('A' + i%26)}, 100)
			if err := rpc.Call(string(servers[0].Addr()), rpc.MethodPushData, &rpc.PushDataReq{DataID: id, Data: data, Forward: chain}, nil); err != nil {
				t.Error(err)
				return
			}
			var resp rpc.AppendChunkResp
			if err := rpc.Call(string(servers[0].Addr()), rpc.MethodAppendChunk, &rpc.AppendChunkReq{Handle: 1, DataID: id}, &resp); err != nil {
				t.Error(err)
				return
			}
			offsets[i] = resp.Offset
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	seen := map[int64]bool{}
	for _, off := range offsets {
		if off%100 != 0 || seen[off] {
			t.Fatalf("records overlap or are misaligned: %v", offsets)
		}
		seen[off] = true
	}
	want := readAll(t, servers[0], 1)
	for i, cs := range servers[1:] {
		if !bytes.Equal(readAll(t, cs, 1), want) {
			t.Fatalf("replica %d differs from primary", i+1)
		}
	}
}
