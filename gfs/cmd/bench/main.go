// measures thruput
//
//	runs against a live cluster, for example one started with cmd/cluster
package main

import (
	"crypto/rand"
	"flag"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/client"
	"github.com/dexisback/papers-101/gfs/internal/common"
)

const (
	writeSize = 1 << 20 // bytes per Write call (the paper uses 1 MB)
	readSize  = 4 << 20 // bytes per Read call (the paper uses 4 MB)
)

type result struct {
	op      string
	clients int
	bytes   int64
	took    time.Duration
	errors  int
}

func main() {
	masterAddr := flag.String("master", "127.0.0.1:7000", "master address")
	test := flag.Bool("test", false, "use small test sizes (must match the cluster)")
	clientList := flag.String("clients", "1,2,4", "comma-separated client counts to try")
	mb := flag.Int("mb", 16, "megabytes each client writes, reads and appends")
	flag.Parse()

	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}
	var counts []int
	for _, s := range strings.Split(*clientList, ",") {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			fmt.Fprintln(os.Stderr, "bad -clients value:", s)
			os.Exit(2)
		}
		counts = append(counts, n)
	}

	admin := client.New(cfg, *masterAddr)
	st, err := admin.Status()
	if err != nil {
		fmt.Fprintln(os.Stderr, "can't reach the master:", err)
		os.Exit(1)
	}
	alive := 0
	for _, s := range st.Servers {
		if s.Alive {
			alive++
		}
	}
	perClient := int64(*mb) << 20
	appendSize := min(int64(writeSize), cfg.MaxAppendSize()) // a record may be at most 1/4 chunk
	run := time.Now().UnixNano()                             // keeps file names unique across runs

	fmt.Printf("GFS micro-benchmarks (paper §6.1): %d chunkservers, %.0f MB chunks, %d MB per client\n\n",
		alive, float64(cfg.ChunkSize)/(1<<20), *mb)

	var results []result
	for _, n := range counts {
		files := make([]string, n)
		for i := range files {
			files[i] = fmt.Sprintf("/bench/%d/w%d-%d", run, n, i)
		}

		// Writes: N clients, N different files.
		results = append(results, measure("write", n, func(i int, c *client.Client) (int64, error) {
			if err := c.Create(files[i]); err != nil {
				return 0, err
			}
			buf := randomBytes(writeSize)
			var done int64
			for done < perClient {
				if err := c.Write(files[i], done, buf); err != nil {
					return done, err
				}
				done += writeSize
			}
			return done, nil
		}, cfg, *masterAddr))

		// Reads: random 4 MB regions of the files just written.
		results = append(results, measure("read", n, func(i int, c *client.Client) (int64, error) {
			var done int64
			for done < perClient {
				off := mrand.Int64N(max(1, perClient-readSize))
				data, err := c.Read(files[i], off, readSize)
				if err != nil {
					return done, err
				}
				if len(data) == 0 {
					return done, fmt.Errorf("read of %s returned nothing", files[i])
				}
				done += int64(len(data))
			}
			return done, nil
		}, cfg, *masterAddr))

		// Record appends: N clients, ONE file.
		shared := fmt.Sprintf("/bench/%d/append-%d", run, n)
		if err := admin.Create(shared); err != nil {
			fmt.Fprintln(os.Stderr, "create:", err)
			os.Exit(1)
		}
		results = append(results, measure("append", n, func(i int, c *client.Client) (int64, error) {
			rec := randomBytes(int(appendSize))
			var done int64
			for done < perClient {
				if _, err := c.Append(shared, rec); err != nil {
					return done, err
				}
				done += appendSize
			}
			return done, nil
		}, cfg, *masterAddr))

		// Clean up: delete hides the files; GC frees the space later (§4.4).
		for _, f := range append(files, shared) {
			admin.Delete(f)
		}
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "OP\tCLIENTS\tMB\tSECONDS\tTOTAL MB/s\tPER CLIENT MB/s\tERRORS\t")
	for _, r := range results {
		mbs := float64(r.bytes) / (1 << 20)
		secs := r.took.Seconds()
		fmt.Fprintf(w, "%s\t%d\t%.0f\t%.2f\t%.1f\t%.1f\t%d\t\n",
			r.op, r.clients, mbs, secs, mbs/secs, mbs/secs/float64(r.clients), r.errors)
	}
	w.Flush()
}

// measure runs work on n clients at the same time and times the whole round.
// Each client gets its own client.Client, like separate machines would.
func measure(op string, n int, work func(i int, c *client.Client) (int64, error), cfg common.Config, masterAddr string) result {
	var mu sync.Mutex
	r := result{op: op, clients: n}
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bytes, err := work(i, client.New(cfg, masterAddr))
			mu.Lock()
			defer mu.Unlock()
			r.bytes += bytes
			if err != nil {
				r.errors++
				fmt.Fprintf(os.Stderr, "%s client %d: %v\n", op, i, err)
			}
		}()
	}
	wg.Wait()
	r.took = time.Since(start)
	return r
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}
