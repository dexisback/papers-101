package client

import (
	"fmt"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

const retryDelay = 200 * time.Millisecond

func (c *Client) Write(path string, offset int64, data []byte) error {
	if offset < 0 {
		return fmt.Errorf("bad write offset %d", offset)
	}
	// Existence check up front: a typo'd path fails now, instead of after
	// several seconds of retries in writeChunk.
	if _, err := c.numChunks(path); err != nil {
		return err
	}

	// Same splitting as Read: one piece per chunk. The chunkserver rejects any
	// write that crosses its chunk's end, so we must cut at boundaries here.
	size := c.cfg.ChunkSize
	for len(data) > 0 {
		index := offset / size
		inChunk := offset % size
		n := min(int64(len(data)), size-inChunk) // bytes that fit in this chunk
		if err := c.writeChunk(path, index, inChunk, data[:n]); err != nil {
			return err
		}
		offset += n
		data = data[n:] // slice off what's been written; no copying happens
	}
	return nil
}

// writeChunk retries the whole write sequence until it works
func (c *Client) writeChunk(path string, index, offset int64, data []byte) error {
	deadline := time.Now().Add(c.cfg.LeaseDuration + 3*time.Second)
	for {
		err := c.tryWrite(path, index, offset, data)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("write %s chunk %d: %w", path, index, err)
		}
		time.Sleep(retryDelay)
	}
}

// trywrite is one singular attempt at the paper's write flow
func (c *Client) tryWrite(path string, index, offset int64, data []byte) error {

	var lease rpc.FindLeaseHolderResp
	req := &rpc.FindLeaseHolderReq{Path: path, ChunkIndex: index}
	if err := rpc.Call(c.master, rpc.MethodFindLeaseHolder, req, &lease); err != nil {
		return err
	}

	id := c.nextDataID()
	chain := append([]common.ServerAddr{lease.Primary}, lease.Secondaries...)
	push := &rpc.PushDataReq{DataID: id, Data: data, Forward: chain[1:]}
	if err := rpc.Call(string(chain[0]), rpc.MethodPushData, push, nil); err != nil {
		return err
	}

	write := &rpc.WriteChunkReq{Handle: lease.Handle, DataID: id, Offset: offset}
	if err := rpc.Call(string(lease.Primary), rpc.MethodWriteChunk, write, nil); err != nil {
		return err
	}
	c.noteHandle(path, index, lease.Handle)
	return nil
}

func (c *Client) Append(path string, data []byte) (int64, error) {
	if int64(len(data)) > c.cfg.MaxAppendSize() {
		return 0, fmt.Errorf("append of %d bytes exceeds max %d (1/4 chunk)", len(data), c.cfg.MaxAppendSize())
	}
	chunks, err := c.numChunks(path)
	if err != nil {
		return 0, err
	}
	// Start at the last chunk. An empty file has none, so index 0: asking the
	// master for a lease on index 0 makes it allocate the first chunk.
	index := max(chunks-1, 0)

	deadline := time.Now().Add(c.cfg.LeaseDuration + 3*time.Second)
	for {
		off, full, err := c.tryAppend(path, index, data)
		switch {
		case err == nil && full:
			// The primary padded the chunk; move to the next one. Asking for
			// index+1 makes the master allocate it (or return the one another
			// appender already allocated). This isn't a failure, so the
			// deadline restarts.
			index++
			deadline = time.Now().Add(c.cfg.LeaseDuration + 3*time.Second)
		case err == nil:
			return index*c.cfg.ChunkSize + off, nil // chunk offset -> file offset
		case time.Now().After(deadline):
			return 0, fmt.Errorf("append to %s: %w", path, err)
		default:
			time.Sleep(retryDelay) // failure: retry the same chunk
		}
	}
}

// tryAppend is one attempt: same push-then-commit as tryWrite, but the commit
// is AppendChunk (no offset) and the reply says where the data went.
func (c *Client) tryAppend(path string, index int64, data []byte) (offset int64, full bool, err error) {
	var lease rpc.FindLeaseHolderResp
	req := &rpc.FindLeaseHolderReq{Path: path, ChunkIndex: index}
	if err := rpc.Call(c.master, rpc.MethodFindLeaseHolder, req, &lease); err != nil {
		return 0, false, err
	}

	id := c.nextDataID()
	chain := append([]common.ServerAddr{lease.Primary}, lease.Secondaries...)
	push := &rpc.PushDataReq{DataID: id, Data: data, Forward: chain[1:]}
	if err := rpc.Call(string(chain[0]), rpc.MethodPushData, push, nil); err != nil {
		return 0, false, err
	}

	var resp rpc.AppendChunkResp
	appendReq := &rpc.AppendChunkReq{Handle: lease.Handle, DataID: id}
	if err := rpc.Call(string(lease.Primary), rpc.MethodAppendChunk, appendReq, &resp); err != nil {
		return 0, false, err
	}
	c.noteHandle(path, index, lease.Handle)
	return resp.Offset, resp.ChunkFull, nil
}

//roles:
//cuts data at chunk boundaries
//for each piece it asks the master who the primary is  -> pushes the data down the chain of replicas -> tells the primary to commit it
//also retries until the write succeeds or the dead primary's lease runs out
