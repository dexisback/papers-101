package client

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const cacheTTL = time.Minute //how long a cached chunk location stays trusted.

// chunkKey is the question that the client asks the master : "for this file, which chunk is number N? "
type chunkKey struct {
	path  string
	index int64
}

// master's ans, also when we stop trusting master
type chunkLocations struct {
	handle   common.ChunkHandle
	replicas []common.ServerAddr
	expires  time.Time
}

type Client struct {
	cfg     common.Config
	master  string //master's address . like 127.0.0.1:7000 or smth
	shadows []string
	id      string
	seq     atomic.Uint64

	mu    sync.Mutex
	cache map[chunkKey]chunkLocations //chunklocation map. mutex because plain map is not safe for concurrent use in go
}

func New(cfg common.Config, masterAddr string, shadows ...string) *Client {
	var b [6]byte
	rand.Read(b[:])
	return &Client{
		cfg:     cfg,
		master:  masterAddr,
		shadows: shadows,
		id:      hex.EncodeToString(b[:]),
		cache:   make(map[chunkKey]chunkLocations),
	}
}

// ask for read from the primary (for a shadows), and if the primary doesnt respond, then ask for reads in turns from the other shadows
func (c *Client) askForRead(method string, req, resp any) error {
	var err error
	for _, addr := range append([]string{c.master}, c.shadows...) {
		err = rpc.Call(addr, method, req, resp)
		var remote *rpc.RemoteError
		if err == nil || errors.As(err, &remote) {
			return err
		}
	}
	return err
}

//---namespace operations:---

func (c *Client) Create(path string) error {
	return rpc.Call(c.master, rpc.MethodCreateFile, &rpc.CreateFileReq{Path: path}, nil)
}

func (c *Client) Delete(path string) error {
	return rpc.Call(c.master, rpc.MethodDeleteFile, &rpc.DeleteFileReq{Path: path}, nil)
}

func (c *Client) List(prefix string) ([]string, error) {
	var resp rpc.ListFilesResp
	// if err := rpc.Call(c.master, rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: prefix}, &resp); err != nil {
	if err := c.askForRead(rpc.MethodListFiles, &rpc.ListFilesReq{Prefix: prefix}, &resp); err != nil {
		return nil, err
	}
	return resp.Paths, nil
}

//-------

// numChunks asks the master how many chunks a file has.
// why? because the master does NOT track exact byte length,
// so Read uses this to know where the file ends, and Write uses it as a checker for ki does this file exist or no
// Snapshot copies a file, or a whole directory tree, instantly (paper 3.4).
func (c *Client) Snapshot(src, dst string) error {
	return rpc.Call(c.master, rpc.MethodSnapshot, &rpc.SnapshotReq{Src: src, Dst: dst}, nil)
}

// Undelete brings back a deleted file. hidden is its name under /.deleted/,
// as List("/.deleted/") shows it.
func (c *Client) Undelete(hidden string) error {
	return rpc.Call(c.master, rpc.MethodUndelete, &rpc.UndeleteReq{Path: hidden}, nil)
}

// SetReplication sets how many copies each chunk of path should have.
// Raise it for a "hot" file that many clients read at once.
func (c *Client) SetReplication(path string, factor int) error {
	return rpc.Call(c.master, rpc.MethodSetReplication, &rpc.SetReplicationReq{Path: path, Factor: factor}, nil)
}

// Status asks a master for its view of the cluster. Like other reads,
// it falls back to a shadow when the primary is down.
func (c *Client) Status() (*rpc.StatusResp, error) {
	var resp rpc.StatusResp
	if err := c.askForRead(rpc.MethodStatus, &rpc.Empty{}, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) numChunks(path string) (int64, error) {
	var resp rpc.GetFileInfoResp
	// if err := rpc.Call(c.master, rpc.MethodGetFileInfo, &rpc.GetFileInfoReq{Path: path}, &resp); err != nil {
	if err := c.askForRead(rpc.MethodGetFileInfo, &rpc.GetFileInfoReq{Path: path}, &resp); err != nil {
		return 0, err
	}
	return resp.NumChunks, nil
}

// locate returns the replicas of 1 chunk, asking the master again only when the answer is alr not cached.
func (c *Client) locate(path string, index int64) (chunkLocations, error) {
	key := chunkKey{path, index}

	// 1. Cache hit? Lock only around the map access, not the network call below.
	c.mu.Lock()
	loc, ok := c.cache[key]
	c.mu.Unlock()
	if ok && time.Now().Before(loc.expires) {
		return loc, nil
	}

	// 2. Miss or expired: ask the master.
	var resp rpc.GetChunkLocationsResp
	req := &rpc.GetChunkLocationsReq{Path: path, ChunkIndex: index}
	// if err := rpc.Call(c.master, rpc.MethodGetLocations, req, &resp); err != nil {
	if err := c.askForRead(rpc.MethodGetLocations, req, &resp); err != nil { // CHANGED: was rpc.Call(c.master, ...)
		return chunkLocations{}, err
	}

	// 3. Remember the answer for cacheTTL.
	loc = chunkLocations{
		handle:   resp.Handle,
		replicas: resp.Replicas,
		expires:  time.Now().Add(cacheTTL),
	}
	c.mu.Lock()
	c.cache[key] = loc
	c.mu.Unlock()
	return loc, nil
}

// we drop a stale cache entry using forget. so the next locate() goes back to the master for a fresh list
func (c *Client) forget(path string, index int64) {
	c.mu.Lock()
	delete(c.cache, chunkKey{path, index})
	c.mu.Unlock()
}

// noteHandle is called after a successful write. if the master answered with a different
// chunk handle than the cached one (copy-on-write gave this file a new chunk), drop the
// cached entry, or the next read would go to the old chunk and miss the write.
func (c *Client) noteHandle(path string, index int64, h common.ChunkHandle) {
	key := chunkKey{path, index}
	c.mu.Lock()
	if loc, ok := c.cache[key]; ok && loc.handle != h {
		delete(c.cache, key)
	}
	c.mu.Unlock()
}

func (c *Client) nextDataID() string {
	return fmt.Sprintf("%s-%d", c.id, c.seq.Add(1))
}

//roles:
//set up the client and talk to master
//handles the file commands (create, delete, list)
//ask how many chunks does a file have
//cache where each chunk lives so the master isnt asked every time
