// Command master runs the single GFS master.
//
//	go run ./cmd/master -addr 127.0.0.1:7000
//
// It holds all metadata in memory (namespace, file -> chunks, chunk versions)
// and learns where chunks live from chunkserver heartbeats.
// Metadata changes are logged to -dir so a restart loses nothing.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/master"
)

func main() {
	// flag defines command-line options: name, default value, help text.
	// Each call returns a pointer; the value is filled in by flag.Parse().
	addr := flag.String("addr", "127.0.0.1:7000", "address to listen on")
	dir := flag.String("dir", "./data/master", "directory for the operation log and checkpoints")
	// High availability
	shadowOf := flag.String("shadow-of", "", "run as a read-only shadow of the primary at this address")
	replicas := flag.String("replicas", "", "comma-separated shadow addresses this primary copies its log to")
	test := flag.Bool("test", false, "use small test sizes (1 MB chunks, 2 s leases)")
	verbose := flag.Bool("v", false, "log every RPC")
	logFile := flag.String("log", "", "write logs as JSON lines to this file instead of stderr")
	flag.Parse()

	setupLogging(*verbose, *logFile)

	// Every process in the cluster must use the same config: if the client
	// thinks chunks are 1 MB and the servers think 64 MB, offsets break.
	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}

	// New replays the oplog in -dir before it starts serving.
	// Start a shadow or a primary.
	var m *master.Master
	var err error
	if *shadowOf != "" {
		m, err = master.NewShadow(cfg, *addr, *dir, *shadowOf)
	} else {
		m, err = master.New(cfg, *addr, *dir)
	}
	if err != nil {
		slog.Error("start master", "err", err)
		os.Exit(1)
	}
	if *replicas != "" {
		m.ReplicateTo(strings.Split(*replicas, ",")...)
	}
	slog.Info("master listening", "addr", m.Addr(), "shadow_of", *shadowOf, "replicas", *replicas, "chunk_size", cfg.ChunkSize)

	// Serve blocks forever, handling RPCs, until the listener is closed.
	// Ctrl+C kills the process; every metadata change is already fsynced to
	// -dir, so the next start picks up where this one left off.
	if err := m.Serve(); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}

// setupLogging sends logs to stderr as readable text. With -v it also shows
// Debug lines, which is where the rpc package logs every call.
// With -log, logs go to that file instead, one JSON object per line.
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
