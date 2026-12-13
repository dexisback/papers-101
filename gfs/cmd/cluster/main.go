//this runs the ENTIRE gfs cluster in one command: a primary master, a shadow master, and n chunkservers spread over a few racks.

//	go run ./cmd/cluster -test

package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/dexisback/papers-101/gfs/internal/chunkserver"
	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/master"
)

func main() {
	dir := flag.String("dir", "./data/cluster", "where every server keeps its data")
	n := flag.Int("n", 4, "number of chunkservers")
	racks := flag.Int("racks", 3, "spread chunkservers over this many racks")
	port := flag.Int("port", 7000, "first port (see the list at the top of this file)")
	shadow := flag.Bool("shadow", true, "also run a shadow master on port+1")
	test := flag.Bool("test", false, "use small test sizes (1 MB chunks, 2 s leases)")
	verbose := flag.Bool("v", false, "log every RPC")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	cfg := common.DefaultConfig()
	if *test {
		cfg = common.TestConfig()
	}
	addr := func(p int) string { return fmt.Sprintf("127.0.0.1:%d", p) }
	masterAddr, shadowAddr := addr(*port), addr(*port+1)

	// Every server we start is remembered so Ctrl+C can close them all.
	var closers []func() error
	fail := func(what string, err error) {
		slog.Error(what, "err", err)
		for _, c := range closers {
			c()
		}
		os.Exit(1)
	}

	// The shadow starts first, so the primary can sync it straight away
	var shadows []string
	if *shadow {
		s, err := master.NewShadow(cfg, shadowAddr, filepath.Join(*dir, "shadow"), masterAddr)
		if err != nil {
			fail("start shadow", err)
		}
		go s.Serve()
		closers = append(closers, s.Close)
		shadows = []string{shadowAddr}
	}

	m, err := master.New(cfg, masterAddr, filepath.Join(*dir, "master"))
	if err != nil {
		fail("start master", err)
	}
	m.ReplicateTo(shadows...)
	go m.Serve()
	closers = append(closers, m.Close)

	for i := 0; i < *n; i++ {
		cs, err := chunkserver.New(cfg, chunkserver.Options{
			Addr:       addr(*port + 10 + i),
			MasterAddr: masterAddr,
			Shadows:    shadows,
			Dir:        filepath.Join(*dir, fmt.Sprintf("cs%d", i)),
			Rack:       fmt.Sprintf("rack%d", i%*racks),
		})
		if err != nil {
			fail("start chunkserver", err)
		}
		go cs.Serve()
		closers = append(closers, cs.Close)
	}

	testFlag := ""
	if *test {
		testFlag = " -test"
	}
	shadowFlag := ""
	if *shadow {
		shadowFlag = " -shadows " + shadowAddr
	}
	fmt.Printf("\nGFS cluster running: master %s, %d chunkservers (data in %s)\n", masterAddr, *n, *dir)
	fmt.Printf("try:   go run ./cmd/gfs%s -master %s%s status\n", testFlag, masterAddr, shadowFlag)
	fmt.Printf("bench: go run ./cmd/bench%s -master %s\n", testFlag, masterAddr)
	fmt.Printf("Ctrl+C to stop.\n\n")

	// Block until Ctrl+C, then shut every server down (newest first)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	for i := len(closers) - 1; i >= 0; i-- {
		closers[i]()
	}
	fmt.Println("stopped")
}
