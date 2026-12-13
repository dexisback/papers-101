package chunkserver

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type Options struct {
	Addr       string //listening address (ex: 127.0.0.1:7001), also what the masters and the clients dial to
	MasterAddr string
	Dir        string
	Rack       string
	Capacity   int64 //bytes this server might hold, 0 means 100GB
	Shadows    []string
}

type ChunkServer struct {
	cfg       common.Config
	opts      Options
	srv       *rpc.Server
	store     *store
	done      chan struct{}
	closeOnce sync.Once

	pushed *pushBuffer //data pushed by clients, waiting for a write

	mu      sync.Mutex
	leases  map[common.ChunkHandle]*lease //chunks this server is primary for
	applied map[common.ChunkHandle]uint64 //last serial applied per chunk, as a secondary
	cloning map[common.ChunkHandle]bool   //clones in progress; kept out of heartbeats until done
}

func New(cfg common.Config, opts Options) (*ChunkServer, error) {
	if opts.Capacity == 0 {
		opts.Capacity = 100 << 30
	}
	st, err := openStore(opts.Dir, cfg.BlockSize)
	if err != nil {
		return nil, err
	}
	srv, err := rpc.NewServer(opts.Addr)
	if err != nil {
		return nil, err
	}
	cs := &ChunkServer{
		cfg:     cfg,
		opts:    opts,
		srv:     srv,
		store:   st,
		done:    make(chan struct{}),
		pushed:  newPushBuffer(),
		leases:  make(map[common.ChunkHandle]*lease),
		applied: make(map[common.ChunkHandle]uint64),
		cloning: make(map[common.ChunkHandle]bool),
	}

	rpc.Handle(srv, rpc.MethodCreateChunk, cs.createChunk)
	rpc.Handle(srv, rpc.MethodReadChunk, cs.readChunk)
	rpc.Handle(srv, rpc.MethodGrantLease, cs.grantLease)
	rpc.Handle(srv, rpc.MethodUpdateVersion, cs.updateVersion)
	rpc.Handle(srv, rpc.MethodPushData, cs.pushData)
	rpc.Handle(srv, rpc.MethodWriteChunk, cs.writeChunk)
	rpc.Handle(srv, rpc.MethodApplyMutation, cs.applyMutation)
	rpc.Handle(srv, rpc.MethodAppendChunk, cs.appendChunk)
	rpc.Handle(srv, rpc.MethodRevokeLease, cs.revokeLease)
	rpc.Handle(srv, rpc.MethodSnapshotChunk, cs.snapshotChunk)
	return cs, nil
}

//addr returns the real listening address, so tests can use port 0 and ask what the OS picked
//serve  starts the heartbeat loop -> blocks serving rpc requests.
//close closes done channel which ultimately stops the heartbeat loop and rpc listener

func (cs *ChunkServer) Addr() common.ServerAddr { return common.ServerAddr(cs.srv.Addr()) }

func (cs *ChunkServer) Serve() error {
	go cs.heartbeatLoop()
	go cs.scrubLoop()
	return cs.srv.Serve()
}

// Close is safe to call more than once; only the first call does anything.
func (cs *ChunkServer) Close() error {
	var err error
	cs.closeOnce.Do(func() {
		close(cs.done)
		err = cs.srv.Close()
	})
	return err
}

func (cs *ChunkServer) heartbeatLoop() {
	cs.sendHeartbeat()
	ticker := time.NewTicker(cs.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			cs.sendHeartbeat()
			cs.pushed.expire()
		case <-cs.done:
			return
		}
	}
}

func (cs *ChunkServer) sendHeartbeat() {
	req := &rpc.HeartbeatReq{
		Addr:        cs.Addr(),
		Rack:        cs.opts.Rack,
		FreeBytes:   max(0, cs.opts.Capacity-cs.store.used()),
		Chunks:      cs.reportable(),
		ExtendLease: cs.leasesToExtend(),
		Corrupt:     cs.store.corrupted(),
	}
	//shadows get the same report so they know where chunks live. we make each caller run in its own goroutine.
	for _, addr := range cs.opts.Shadows {
		go rpc.Call(addr, rpc.MethodHeartbeat, req, &rpc.HeartbeatResp{})
	}
	var resp rpc.HeartbeatResp
	if err := rpc.Call(cs.opts.MasterAddr, rpc.MethodHeartbeat, req, &resp); err != nil {
		slog.Warn("heartbeat failed", "server", cs.Addr(), "err", err)
		return
	}
	for _, h := range resp.LeaseExtended {
		cs.extendLease(h, resp.LeaseDuration)
	}
	cs.handleOrders(&resp)
}

func (cs *ChunkServer) createChunk(req *rpc.CreateChunkReq) (*rpc.Empty, error) {
	return nil, cs.store.create(req.Handle, req.Version)
}

func (cs *ChunkServer) readChunk(req *rpc.ReadChunkReq) (*rpc.ReadChunkResp, error) {
	if req.Offset < 0 || req.Length < 0 {
		return nil, fmt.Errorf("bad read range %d+%d", req.Offset, req.Length)
	}
	data, err := cs.store.read(req.Handle, req.Offset, req.Length)
	if err != nil {
		return nil, err
	}
	return &rpc.ReadChunkResp{Data: data}, nil
}
