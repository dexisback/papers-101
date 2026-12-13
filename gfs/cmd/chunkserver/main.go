//commmand chunkserver runs 1 GFS chunkserver

// stores chunks as plain files in -dir and heartbeats to the master, reporting every chunk it holds
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/dexisback/papers-101/gfs/internal/chunkserver"
	"github.com/dexisback/papers-101/gfs/internal/common"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "address to listen on (must be dialable: use a real host, not :7001)")
	masterAddr := flag.String("master", "127.0.0.1:7000", "master address")
	shadows := flag.String("shadows", "", "comma-separated shadow master addresses (they get heartbeats too)")
	dir := flag.String("dir", "", "directory to store chunks in (required)")
	rack := flag.String("rack", "rack0", "rack label, used for rack-aware replica placement")
	capacity := flag.Int64("capacity", 0, "bytes this server may hold (0 = 100 GB)")
	test := flag.Bool("test", false, "use small test sizes (must match the master)")
	verbose := flag.Bool("v", false, "log every RPC")
	logFile := flag.String("log", "", "write logs as JSON lines to this file instead of stderr")
	flag.Parse()

	setupLogging(*verbose, *logFile)

	if *dir == "" {
		// Each chunkserver needs its OWN directory. Two servers sharing one
		// folder would both claim the same chunks and corrupt each other.
		slog.Error("-dir is required")
		os.Exit(2)
	}

	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}

	// New opens the store, which scans -dir and reloads any chunks left from a previous run. The first heartbeat then tells the master about them
	cs, err := chunkserver.New(cfg, chunkserver.Options{
		Addr:       *addr,
		MasterAddr: *masterAddr,
		Shadows:    splitList(*shadows),
		Dir:        *dir,
		Rack:       *rack,
		Capacity:   *capacity,
	})
	if err != nil {
		slog.Error("start chunkserver", "err", err)
		os.Exit(1)
	}
	slog.Info("chunkserver listening", "addr", cs.Addr(), "master", *masterAddr, "dir", *dir)

	// Serve starts the heartbeat loop, then blocks handling RPCs.
	if err := cs.Serve(); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}

func setupLogging(verbose bool, path string) {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	opts := &slog.HandlerOptions{Level: level}
	var h slog.Handler = slog.NewTextHandler(os.Stderr, opts)
	if path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			fmt.Fprintln(os.Stderr, "open log file:", err)
			os.Exit(1)
		}
		h = slog.NewJSONHandler(f, opts)
	}
	slog.SetDefault(slog.New(h))
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}
