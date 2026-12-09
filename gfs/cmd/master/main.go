package main

import (
	"flag"
	"log/slog"
	"os"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/master"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7000", "address to listen on")
	dir := flag.String("dir", "./data/master", "directory for the operation log and checkpoints")
	test := flag.Bool("test", false, "use small test sizes (1 MB chunks, 2 s leases)")
	verbose := flag.Bool("v", false, "log every RPC")
	flag.Parse()

	setupLogging(*verbose)

	//if the client thinks the chunks are 1Mb, and the servers think 64Mb, then offsets break. so we need common
	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}
	m, err := master.New(cfg, *addr, *dir)
	if err != nil {
		slog.Error("start master", "err", err)
		os.Exit(1)
	}
	slog.Info("master listening", "addr", m.Addr(), "chunk_size", cfg.ChunkSize)

	if err := m.Serve(); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}

}

// setupLogging makes slog print readable lines to stderr
// with -v flag it also shows Debug lines
func setupLogging(verbose bool) {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})
	slog.SetDefault(slog.New(h))
}
