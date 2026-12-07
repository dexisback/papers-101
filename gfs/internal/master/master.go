package master

import (
	"sync"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

//paper has one sync.RWMutex all across the master that protects it

type Master struct {
	cfg        common.Config
	srv        *rpc.Server
	mu         sync.RWMutex
	files      map[string]*file
	chunks     map[common.ChunkHandle]*chunk
	servers    map[common.ServerAddr]*server
	nextHandle common.ChunkHandle
}

func New(cfg common.Config, addr string) (*Master, error) {
	srv, err := rpc.NewServer(addr)
	if err != nil {
		return nil, err
	}
	m := &Master{
		cfg:     cfg,
		srv:     srv,
		files:   make(map[string]*file),
		chunks:  make(map[common.ChunkHandle]*chunk),
		servers: make(map[common.ServerAddr]*server),
	}

	rpc.Handle(srv, rpc.MethodCreateFile, m.createFile)
	rpc.Handle(srv, rpc.MethodDeleteFile, m.deleteFile)
	rpc.Handle(srv, rpc.MethodListFiles, m.listFiles)
	rpc.Handle(srv, rpc.MethodGetFileInfo, m.getFileInfo)
	rpc.Handle(srv, rpc.MethodGetLocations, m.getChunkLocations)
	rpc.Handle(srv, rpc.MethodFindLeaseHolder, m.findLeaseHolder)
	rpc.Handle(srv, rpc.MethodHeartbeat, m.heartbeat)

	return m, nil
}

func (m *Master) Addr() string { return m.srv.Addr() }
func (m *Master) Serve() error { return m.srv.Serve() }
func (m *Master) Close() error { return m.srv.Close() }
