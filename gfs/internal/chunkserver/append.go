//if like 50 web servers be writing log lines into one shared file, how would each Write know where to put its line at which byte
//with record append, the writer jus says ki "add this to the end , wherever the end is rn"
//the "wherever end" position is decided by primary (the server holding the lease currently)

// NOTE: when a chunk is almost full (ex: the incoming append is of 50 bytes and the chunk only has 10), then things dont split. rather, the primary fills those last 10 bytes with zeros (padding)
// and the singular 50 goes into a single chunk
package chunkserver

import (
	"fmt"
	"log/slog"

	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

func (cs *ChunkServer) appendChunk(req *rpc.AppendChunkReq) (*rpc.AppendChunkResp, error) {
	data, ok := cs.pushed.get(req.DataID)
	if !ok {
		return nil, fmt.Errorf("no pushed data for %q", req.DataID)
	}

	if int64(len(data)) > cs.cfg.MaxAppendSize() {
		return nil, fmt.Errorf("record of %d bytes exceeds max append size %d", len(data), cs.cfg.MaxAppendSize())
	}
	l, err := cs.activeLease(req.Handle)
	if err != nil {
		return nil, err // ask the master again because this was not the primary
	}

	l.mu.Lock() //per lease mutex
	defer l.mu.Unlock()
	if l.revoked {
		return nil, fmt.Errorf("lease on chunk %d was revoked", req.Handle)
	}

	// NOTE: the offset is wherever the PRIMARY's copy currently ends.
	// The primary always applies first, so its copy is never shorter than a
	// secondary's. A secondary that missed an earlier append just gets a gap
	// (zeros) before this offset; that region is "inconsistent"
	offset, ok := cs.store.length(req.Handle)
	if !ok {
		return nil, fmt.Errorf("chunk %d not found", req.Handle)
	}
	l.serial++
	apply := &rpc.ApplyMutationReq{Handle: req.Handle, Serial: l.serial, DataID: req.DataID, Offset: offset}

	if offset+int64(len(data)) > cs.cfg.ChunkSize {
		pad := make([]byte, cs.cfg.ChunkSize-offset) // padding zeros
		if err := cs.store.writeAt(req.Handle, offset, pad); err != nil {
			return nil, err
		}
		apply.Pad = true
		if err := forward(l.secondaries, apply); err != nil {
			return nil, err
		}
		cs.pushed.drop(req.DataID)
		slog.Debug("append padded chunk", "chunk", req.Handle, "from", offset)
		return &rpc.AppendChunkResp{ChunkFull: true}, nil
	}

	if err := cs.store.writeAt(req.Handle, offset, data); err != nil {
		return nil, err
	}
	if err := forward(l.secondaries, apply); err != nil {
		return nil, err // client retries the whole append -> possible duplicate
	}
	cs.pushed.drop(req.DataID)
	slog.Debug("append applied", "chunk", req.Handle, "serial", l.serial, "offset", offset, "bytes", len(data))
	return &rpc.AppendChunkResp{Offset: offset}, nil
}
