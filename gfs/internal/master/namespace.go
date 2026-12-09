//covers create/delete/list and fiel info. each handler locks the mutex, touches the `files` maps and returns .
//a handler that returns nil, nil sends an empty reply

package master

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
	"github.com/dexisback/papers-101/gfs/internal/rpc"
)

type file struct {
	chunks []common.ChunkHandle
}

// slop handler: (/s)
func validPath(p string) error {
	if !strings.HasPrefix(p, "/") || len(p) < 2 || strings.HasSuffix(p, "/") {
		return fmt.Errorf("invalid path %q", p)
	}

	if strings.HasPrefix(p, hiddenPrefix) {
		return fmt.Errorf("%s is reserved for deleted files", hiddenPrefix)
	}

	return nil
}

func (m *Master) createFile(req *rpc.CreateFileReq) (*rpc.Empty, error) {
	if err := validPath(req.Path); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.files[req.Path]; ok {
		return nil, fmt.Errorf("%s already exists", req.Path)
	}
	return nil, m.commit(logRecord{Op: opCreate, Path: req.Path})

	// m.files[req.Path] = &file{}
	// return nil, nil
}

func (m *Master) deleteFile(req *rpc.DeleteFileReq) (*rpc.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// if _, ok := m.files[req.Path]; !ok {
	// 	return nil, fmt.Errorf("%s not found", req.Path)
	// }
	if _, ok := m.files[req.Path]; !ok || strings.HasPrefix(req.Path, hiddenPrefix) {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	return nil, m.commit(logRecord{Op: opHide, Path: req.Path, Time: time.Now().UnixNano()})
	// return nil, m.commit(logRecord{Op: opDelete, Path: req.Path})

	// delete(m.files, req.Path)
	// return nil, nil
}

func (m *Master) listFiles(req *rpc.ListFilesReq) (*rpc.ListFilesResp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	showHidden := strings.HasPrefix(req.Prefix, hiddenPrefix)
	var paths []string
	for p := range m.files {
		if !strings.HasPrefix(p, req.Prefix) {
			continue
		}
		if strings.HasPrefix(p, hiddenPrefix) && !showHidden {
			continue
		}
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return &rpc.ListFilesResp{Paths: paths}, nil
}

func (m *Master) getFileInfo(req *rpc.GetFileInfoReq) (*rpc.GetFileInfoResp, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	f, ok := m.files[req.Path]
	if !ok {
		return nil, fmt.Errorf("%s not found", req.Path)
	}
	return &rpc.GetFileInfoResp{NumChunks: int64(len(f.chunks))}, nil
}
