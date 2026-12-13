package master

import (
	"fmt"
	"sync"
	"time"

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

	pending map[common.ChunkHandle]bool

	//durability state: used by oplog.go
	dir             string
	log             *opLog
	sinceCheckpoint int        //records since the last checkpoint
	checkpointEvery int        //checkpoint after this many records
	cpMu            sync.Mutex //cuz only one checkpoint at a time
	seq             uint64
	leaseGraceUntil time.Time

	done chan struct{} //closed by Close(), closes the bg loop of replicas.go
	once sync.Once     //making Close() safe to be called twice

	ns       *nsLocks //per-path read/write locks , used in namespace.go
	shadowOf string
	replicas []string
	wanted   map[common.ChunkHandle]int // copies each chunk should have (replicas.go); guarded by mu
}

func New(cfg common.Config, addr string, dir string) (*Master, error) {
	// // srv, err := rpc.NewServer(addr)
	// // if err != nil {
	// // 	return nil, err
	// // }
	//
	//	m := &Master{
	//		cfg:             cfg,
	//		files:           make(map[string]*file),
	//		chunks:          make(map[common.ChunkHandle]*chunk),
	//		servers:         make(map[common.ServerAddr]*server),
	//		pending:         make(map[common.ChunkHandle]bool),
	//		dir:             dir,
	//		checkpointEvery: defaultCheckpointEvery,
	//		done:            make(chan struct{}),
	//		ns:              newNSLocks(),
	//	}
	//
	// //first we rebuild state from disk first, only then open the network:
	// recovered, err := m.recover()
	//
	//	if err != nil {
	//		return nil, fmt.Errorf("recover %s: %w", dir, err)
	//	}
	//
	//	if recovered {
	//		m.leaseGraceUntil = time.Now().Add(cfg.LeaseDuration)
	//	}
	//
	// srv, err := rpc.NewServer(addr)
	//
	//	if err != nil {
	//		m.log.close()
	//		return nil, err
	//	}
	//
	// m.srv = srv
	//
	// rpc.Handle(srv, rpc.MethodCreateFile, m.createFile)
	// rpc.Handle(srv, rpc.MethodDeleteFile, m.deleteFile)
	// rpc.Handle(srv, rpc.MethodListFiles, m.listFiles)
	// rpc.Handle(srv, rpc.MethodGetFileInfo, m.getFileInfo)
	// rpc.Handle(srv, rpc.MethodGetLocations, m.getChunkLocations)
	// rpc.Handle(srv, rpc.MethodFindLeaseHolder, m.findLeaseHolder)
	// rpc.Handle(srv, rpc.MethodHeartbeat, m.heartbeat)
	// rpc.Handle(srv, rpc.MethodSnapshot, m.takeSnapshot)
	//
	// return m, nil
	return newMaster(cfg, addr, dir, "")
}

func newMaster(cfg common.Config, addr, dir, shadowOf string) (*Master, error) {
	m := &Master{
		cfg:             cfg,
		files:           make(map[string]*file),
		chunks:          make(map[common.ChunkHandle]*chunk),
		servers:         make(map[common.ServerAddr]*server),
		pending:         make(map[common.ChunkHandle]bool),
		dir:             dir,
		checkpointEvery: defaultCheckpointEvery,
		done:            make(chan struct{}),
		ns:              newNSLocks(),
		shadowOf:        shadowOf,
	}

	// Rebuild state from disk first; only then open the network.
	recovered, err := m.recover()
	if err != nil {
		return nil, fmt.Errorf("recover %s: %w", dir, err)
	}
	if recovered {
		m.leaseGraceUntil = time.Now().Add(cfg.LeaseDuration)
	}

	srv, err := rpc.NewServer(addr)
	if err != nil {
		m.log.close()
		return nil, err
	}
	m.srv = srv

	if m.isShadow() {
		m.registerShadowHandlers()
		return m, nil
	}
	rpc.Handle(srv, rpc.MethodCreateFile, m.createFile)
	rpc.Handle(srv, rpc.MethodDeleteFile, m.deleteFile)
	rpc.Handle(srv, rpc.MethodListFiles, m.listFiles)
	rpc.Handle(srv, rpc.MethodGetFileInfo, m.getFileInfo)
	rpc.Handle(srv, rpc.MethodGetLocations, m.getChunkLocations)
	rpc.Handle(srv, rpc.MethodFindLeaseHolder, m.findLeaseHolder)
	rpc.Handle(srv, rpc.MethodHeartbeat, m.heartbeat)
	rpc.Handle(srv, rpc.MethodSnapshot, m.takeSnapshot)
	rpc.Handle(srv, rpc.MethodUndelete, m.undelete)
	rpc.Handle(srv, rpc.MethodSetReplication, m.setReplication)
	rpc.Handle(srv, rpc.MethodStatus, m.status)
	return m, nil
}

func (m *Master) Addr() string { return m.srv.Addr() }

func (m *Master) Serve() error {
	if !m.isShadow() {
		go m.maintenanceLoop()
	}
	return m.srv.Serve()
}

//	func (m *Master) Close() error {
//		err := m.srv.Close()
//		m.mu.Lock()
//		m.log.close()
//		m.mu.Unlock()
//		return err
//	}
//
// close now closes the bg loop asw:
func (m *Master) Close() error {
	m.once.Do(func() { close(m.done) })
	err := m.srv.Close()
	m.mu.Lock()
	m.log.close()
	m.mu.Unlock()
	return err
}
