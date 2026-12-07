package chunkserver

import (
	"fmt"
	"log/slog"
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

}

type ChunkServer struct {
	cfg   common.Config
	opts  Options
	srv   *rpc.Server
	store *store
	done  chan struct{}
}

func New(cfg common.Config, opts Options) (*ChunkServer, error) {
	if opts.Capacity == 0 {
		opts.Capacity = 100 << 30
	}
	st, err := openStore(opts.Dir)
	if err != nil {
		return nil, err
	}
	srv, err := rpc.NewServer(opts.Addr)
	if err != nil {
		return nil, err
	}
	cs := &ChunkServer{cfg: cfg, opts: opts, srv: srv, store: st, done: make(chan struct{})}

	rpc.Handle(srv, rpc.MethodCreateChunk, cs.createChunk)
	rpc.Handle(srv, rpc.MethodReadChunk, cs.readChunk)
	return cs, nil
}

//addr returns the real listening address, so tests can use port 0 and ask what the OS picked
//serve  starts the heartbeat loop -> blocks serving rpc requests.
//close closes done channel which ultimately stops the heartbeat loop and rpc listener

func (cs *ChunkServer) Addr() common.ServerAddr { return common.ServerAddr(cs.srv.Addr()) }

func (cs *ChunkServer) Serve() error {
	go cs.heartbeatLoop()
	return cs.srv.Serve()
}

func (cs *ChunkServer) Close() error {
	close(cs.done)
	return cs.srv.Close()
}

func (cs *ChunkServer) heartbeatLoop() {
	cs.sendHeartbeat()
	ticker := time.NewTicker(cs.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			cs.sendHeartbeat()
		case <-cs.done:
			return
		}
	}
}

func (cs *ChunkServer) sendHeartbeat() {
	req := &rpc.HeartbeatReq{
		Addr:      cs.Addr(),
		Rack:      cs.opts.Rack,
		FreeBytes: max(0, cs.opts.Capacity-cs.store.used()),
		Chunks:    cs.store.list(),
	}
	var resp rpc.HeartbeatResp
	if err := rpc.Call(cs.opts.MasterAddr, rpc.MethodHeartbeat, req, &resp); err != nil {
		slog.Warn("heartbeat failed", "server", cs.Addr(), "err", err)
	}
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

//TODO: ⚠️⚠️calling close should only be allowed once. if done twice, it causes panic. make safeguard for this⚠️⚠️⚠️"
