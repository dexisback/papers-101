package client

import (
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

// Read returns up to length bytes starting at offset, fewer if the file ends first.
func (c *Client) Read(path string, offset, length int64) ([]byte, error) {
	if offset < 0 || length < 0 {
		return nil, fmt.Errorf("bad read range %d+%d", offset, length)
	}
	chunks, err := c.numChunks(path) //ask master for number of chunks
	if err != nil {
		return nil, err
	}

	size := c.cfg.ChunkSize
	var out []byte

	//step 1 : byte offset -> chunk index (for example: chunkSize = 1MB, offset = 2.5MB -> index 2 , inChunk 0.5MB)
	for length > 0 {
		index := offset / size
		if index >= chunks { //means we're past the last chunk
			break
		}
		inChunk := offset % size          //position inside that chunk
		want := min(length, size-inChunk) //dont read past this chunk's end

		data, err := c.readChunk(path, index, inChunk, want)
		if err != nil {
			return out, err // return what we got so far, plus the error
		}
		out = append(out, data...) // `data...` spreads the slice into append

		// The chunkserver returns fewer bytes than asked if the chunk is shorter.
		if got := int64(len(data)); got < want {
			if index == chunks-1 {
				break
			}
			// Short read on a middle chunk = a hole (never written).
			// Holes read as zeros, so pad and keep going.
			out = append(out, make([]byte, want-got)...)
		}
		offset += want
		length -= want
	}
	return out, nil
}

// ReadFile returns the entire file. asks for the max possible sizes
func (c *Client) ReadFile(path string) ([]byte, error) {
	chunks, err := c.numChunks(path)
	if err != nil {
		return nil, err
	}
	return c.Read(path, 0, chunks*c.cfg.ChunkSize)
}

// readChunk reads one piece of one chunk, with replica fallback.
func (c *Client) readChunk(path string, index, offset, length int64) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ { // attempt 0: cached list, attempt 1: fresh list
		loc, err := c.locate(path, index)
		if err != nil {
			return nil, err
		}

		// Clone before shuffling: the slice belongs to the cache, and we must not reorder shared data that other goroutines might be reading
		replicas := slices.Clone(loc.replicas)
		rand.Shuffle(len(replicas), func(i, j int) {
			replicas[i], replicas[j] = replicas[j], replicas[i]
		})
		for _, addr := range replicas {
			// Fresh resp each call: gob skips zero-value fields, so reusing a
			// variable could leave old Data behind (the gotcha from earlier).
			var resp rpc.ReadChunkResp
			req := &rpc.ReadChunkReq{Handle: loc.handle, Offset: offset, Length: length}
			if err := rpc.Call(string(addr), rpc.MethodReadChunk, req, &resp); err != nil {
				lastErr = err
				continue
			}
			return resp.Data, nil
		}
		c.forget(path, index) // every replica failed: drop the cached locations and ask the master again
	}
	return nil, fmt.Errorf("read %s chunk %d: %w", path, index, lastErr)
}

//read flow for paper:
// 1: client turns (file , byte offset) into (file , chunkIndex)
//2: asks master for that chunk ka handle + replica locations (cached)
//3: reads the bytes directly from the replica

//roles:
//turns a byte into a chunk number
//fetches the bytes straight from a chunkserver
//if one replica is down it tries another, and if all fail it asks the master for a fresh list
