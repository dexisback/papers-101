package tests

// Chaos test: clients keep appending records while servers crash, come back,
// rot on disk, and the master restarts. Afterwards the cluster must heal on
// its own, and every record a client was told "ok" for must be readable.
//
// Every failure here is one the system was built to survive:
//
//	kill a chunkserver      -> leases expire, new primary, re-replication
//	bring it back           -> its stale copies are found and replaced
//	flip a byte on disk     -> checksums catch it, the copy is rebuilt
//	restart the master      -> op log replay, locations from heartbeats
//
// The failures are random but repeatable: the test prints its seed, and
// GFS_CHAOS_SEED=<seed> go test ./tests -run Chaos -v replays the same run.

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/client"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const (
	chaosServers  = 5
	chaosMaxDead  = 2 // with 3 copies of every chunk, at least one stays up
	chaosDuration = 8 * time.Second
)

func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test takes a while; skipped with -short")
	}
	seed := time.Now().UnixNano()
	if s := os.Getenv("GFS_CHAOS_SEED"); s != "" {
		seed, _ = strconv.ParseInt(s, 10, 64)
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))

	c := startCluster(t, chaosServers)
	if err := c.client.Create("/log"); err != nil {
		t.Fatal(err)
	}

	// Writers: each appends records until told to stop and remembers the
	// ones that were acknowledged. Failed appends are expected during chaos.
	var mu sync.Mutex
	acked := make(map[string]bool)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.cfg, c.master.Addr())
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				rec := fmt.Sprintf("w%d-%05d|%s", w, i, strings.Repeat("x", 1000+(i*7919)%6000))
				if err := cl.AppendRecord("/log", []byte(rec)); err != nil {
					time.Sleep(50 * time.Millisecond) // don't spin while the cluster is broken
					continue
				}
				mu.Lock()
				acked[rec] = true
				mu.Unlock()
			}
		}()
	}

	// The chaos monkey.
	dead := make(map[int]bool)
	masterRestarted := false
	var lastCorruption time.Time
	for end := time.Now().Add(chaosDuration); time.Now().Before(end); {
		time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
		switch roll := rng.Intn(10); {
		case roll < 4 && len(dead) < chaosMaxDead:
			i := pickServer(rng, func(i int) bool { return !dead[i] })
			c.servers[i].Close()
			dead[i] = true
			t.Logf("chaos: killed chunkserver %d", i)
		case roll < 7 && len(dead) > 0:
			i := pickServer(rng, func(i int) bool { return dead[i] })
			c.restartServer(t, i, fmt.Sprintf("rack%d", i))
			delete(dead, i)
			t.Logf("chaos: restarted chunkserver %d", i)
		case roll < 9 && len(dead) == 0 && c.healthy() && time.Since(lastCorruption) > 1500*time.Millisecond:
			// Real disks rot rarely compared to how fast GFS repairs: only
			// damage a copy when every chunk is fully replicated, and give
			// the master time (scrub + heartbeat) to notice the last one.
			// Otherwise the test could corrupt all 3 copies of a chunk,
			// which no system can recover from.
			if what := c.corruptRandomReplica(t, rng, "/log"); what != "" {
				lastCorruption = time.Now()
				t.Logf("chaos: corrupted %s", what)
			}
		case !masterRestarted && len(dead) == 0:
			c.restartMaster(t)
			masterRestarted = true
			t.Logf("chaos: restarted the master")
		}
	}
	close(stop)
	wg.Wait()

	// Calm: bring everyone back and let the cluster heal itself.
	for i := range dead {
		c.restartServer(t, i, fmt.Sprintf("rack%d", i))
	}
	healed := func() string { // "" when healed, else what's still wrong
		n, err := c.numChunks(t, "/log")
		if err != nil {
			return err.Error()
		}
		for i := int64(0); i < n; i++ {
			loc, err := c.tryLocations("/log", i)
			if err != nil {
				return fmt.Sprintf("chunk index %d: %v", i, err)
			}
			if len(loc.Replicas) != c.cfg.ReplicationFactor {
				return fmt.Sprintf("chunk index %d (handle %d) has %d copies: %v", i, loc.Handle, len(loc.Replicas), loc.Replicas)
			}
		}
		return ""
	}
	for deadline := time.Now().Add(45 * time.Second); healed() != ""; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("cluster did not heal (seed %d): %s", seed, healed())
		}
	}

	// The invariant: every acknowledged record is in the file.
	records, err := c.client.ReadRecords("/log")
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool, len(records))
	for _, r := range records {
		got[string(r)] = true
	}
	missing := 0
	for rec := range acked {
		if !got[rec] {
			missing++
		}
	}
	t.Logf("%d records acknowledged, %d distinct records read back", len(acked), len(got))
	if missing > 0 {
		t.Fatalf("%d acknowledged records are missing (seed %d)", missing, seed)
	}
	if len(acked) < 100 {
		t.Fatalf("only %d appends succeeded: the cluster made too little progress (seed %d)", len(acked), seed)
	}
}

func (c *cluster) restartServer(t *testing.T, i int, rack string) {
	t.Helper()
	addr := string(c.servers[i].Addr())
	c.servers[i].Close()
	c.servers[i] = c.startServer(t, addr, c.dirs[i], rack)
}

func (c *cluster) numChunks(t *testing.T, path string) (int64, error) {
	var resp rpc.GetFileInfoResp
	err := rpc.Call(c.master.Addr(), rpc.MethodGetFileInfo, &rpc.GetFileInfoReq{Path: path}, &resp)
	return resp.NumChunks, err
}

// healthy reports whether the master sees every chunk fully replicated.
func (c *cluster) healthy() bool {
	st, err := c.client.Status()
	return err == nil && st.UnderReplicated == 0 && st.Lost == 0
}

// pickServer returns a random index i of c.servers with ok(i) true.
func pickServer(rng *rand.Rand, ok func(int) bool) int {
	var candidates []int
	for i := 0; i < chaosServers; i++ {
		if ok(i) {
			candidates = append(candidates, i)
		}
	}
	return candidates[rng.Intn(len(candidates))]
}

// tryLocations is c.locations without t.Fatal: during chaos, errors are normal.
func (c *cluster) tryLocations(path string, index int64) (rpc.GetChunkLocationsResp, error) {
	var loc rpc.GetChunkLocationsResp
	req := &rpc.GetChunkLocationsReq{Path: path, ChunkIndex: index}
	err := rpc.Call(c.master.Addr(), rpc.MethodGetLocations, req, &loc)
	return loc, err
}

// corruptRandomReplica flips one byte of one copy of a random chunk of path.
// It gives up quietly if anything moves under it (chaos is still going on).
func (c *cluster) corruptRandomReplica(t *testing.T, rng *rand.Rand, path string) string {
	n, err := c.numChunks(t, path)
	if err != nil || n == 0 {
		return ""
	}
	index := rng.Int63n(n)
	loc, err := c.tryLocations(path, index)
	if err != nil || len(loc.Replicas) == 0 {
		return ""
	}
	addr := loc.Replicas[rng.Intn(len(loc.Replicas))]
	for i, cs := range c.servers {
		if cs.Addr() != addr {
			continue
		}
		f, err := os.OpenFile(filepath.Join(c.dirs[i], fmt.Sprintf("%d.chunk", loc.Handle)), os.O_RDWR, 0)
		if err != nil {
			return ""
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil || info.Size() == 0 {
			return ""
		}
		at := rng.Int63n(info.Size())
		b := make([]byte, 1)
		f.ReadAt(b, at)
		b[0] ^= 0xFF
		f.WriteAt(b, at)
		return fmt.Sprintf("chunk %d on %s at byte %d", loc.Handle, addr, at)
	}
	return ""
}
