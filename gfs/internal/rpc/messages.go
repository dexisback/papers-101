package rpc

import (
	"time"

	"github.com/dexisback/papers-101/gfs/internal/common"
)

const (
	MethodCreateFile      = "Master.CreateFile"
	MethodDeleteFile      = "Master.DeleteFile"
	MethodListFiles       = "Master.ListFiles"
	MethodSnapshot        = "Master.Snapshot"
	MethodGetFileInfo     = "Master.GetFileInfo"
	MethodGetLocations    = "Master.GetChunkLocations"
	MethodFindLeaseHolder = "Master.FindLeaseHolder"
	MethodHeartbeat       = "Master.Heartbeat"

	MethodCreateChunk    = "ChunkServer.CreateChunk"
	MethodGrantLease     = "ChunkServer.GrantLease"
	MethodUpdateVersion  = "ChunkServer.UpdateVersion"
	MethodSnapshotChunk  = "ChunkServer.SnapshotChunk"
	MethodReadChunk      = "ChunkServer.ReadChunk"
	MethodPushData       = "ChunkServer.PushData"
	MethodWriteChunk     = "ChunkServer.WriteChunk"
	MethodAppendChunk    = "ChunkServer.AppendChunk"
	MethodApplyMutation  = "ChunkServer.ApplyMutation"
	MethodRevokeLease    = "ChunkServer.RevokeLease"
	MethodReplicateLog   = "Master.ReplicateLog"
	MethodInstallState   = "Master.InstallState"
	MethodUndelete       = "Master.Undelete"       // rename a deleted file back
	MethodSetReplication = "Master.SetReplication" // per-file replication level
	MethodStatus         = "Master.Status"         // diagnostics
)

// client -> master
type CreateFileReq struct{ Path string }

type DeleteFileReq struct{ Path string }

type ListFilesReq struct{ Prefix string }
type ListFilesResp struct{ Paths []string }

type SnapshotReq struct{ Src, Dst string }

// UndeleteReq names a hidden file, as "ls /.deleted/" lists it.
type UndeleteReq struct{ Path string }

type SetReplicationReq struct {
	Path   string
	Factor int
}

// StatusResp is a master's view of the cluster. Status takes an Empty request.
type StatusResp struct {
	Shadow          bool   // answered by a shadow master
	Seq             uint64 // last operation log record applied
	Files           int    // visible files
	Deleted         int    // hidden files waiting for GC
	Chunks          int
	UnderReplicated int // chunks with fewer live copies than they should have
	Lost            int // chunks with no live copy at all
	Servers         []ServerStatus
}

type ServerStatus struct {
	Addr      common.ServerAddr
	Rack      string
	Alive     bool
	FreeBytes int64
	Chunks    int
}

type RevokeLeaseReq struct{ Handle common.ChunkHandle }

type GetFileInfoReq struct{ Path string }
type GetFileInfoResp struct{ NumChunks int64 }

type GetChunkLocationsReq struct {
	Path       string
	ChunkIndex int64
}
type GetChunkLocationsResp struct {
	Handle   common.ChunkHandle
	Version  common.ChunkVersion
	Replicas []common.ServerAddr
}

// below is how a writer learns who the primary chunkserver is btw:
type FindLeaseHolderReq struct {
	Path       string
	ChunkIndex int64
}
type FindLeaseHolderResp struct {
	Handle      common.ChunkHandle
	Version     common.ChunkVersion
	Primary     common.ServerAddr
	Secondaries []common.ServerAddr
}

//----//

//chunkserver -> master

type ChunkInfo struct {
	Handle  common.ChunkHandle
	Version common.ChunkVersion
	Length  int64
}

type CloneTask struct {
	Handle  common.ChunkHandle
	Version common.ChunkVersion
	Source  common.ServerAddr
}

type HeartbeatReq struct {
	Addr        common.ServerAddr
	Rack        string
	FreeBytes   int64
	Chunks      []ChunkInfo
	Corrupt     []common.ChunkHandle
	ExtendLease []common.ChunkHandle
}

type HeartbeatResp struct {
	Delete        []common.ChunkHandle
	Clone         []CloneTask
	LeaseExtended []common.ChunkHandle
	LeaseDuration time.Duration
}

//----//

// master -> chunkserver :
type CreateChunkReq struct {
	Handle  common.ChunkHandle
	Version common.ChunkVersion
}

type GrantLeaseReq struct {
	Handle      common.ChunkHandle
	Version     common.ChunkVersion
	Duration    time.Duration
	Secondaries []common.ServerAddr
}

type UpdateVersionReq struct {
	Handle  common.ChunkHandle
	Version common.ChunkVersion
}

type SnapshotChunkReq struct {
	Old, New common.ChunkHandle
	Version  common.ChunkVersion
}

// client (or chunkserver) -> to another chunkserver. basically reads
type ReadChunkReq struct {
	Handle common.ChunkHandle
	Offset int64
	Length int64
}

type ReadChunkResp struct{ Data []byte }

// PushData carries the bytes along a chain: the receiver buffers them under DataID and forwards to the first address in Forward, passing on the rest
type PushDataReq struct {
	DataID  string
	Data    []byte
	Forward []common.ServerAddr
}

//whats the need for chaining? because you need to send to multiple replicas

type WriteChunkReq struct {
	Handle common.ChunkHandle
	DataID string
	Offset int64
}

type AppendChunkReq struct {
	Handle common.ChunkHandle
	DataID string
}
type AppendChunkResp struct {
	Offset    int64
	ChunkFull bool
}

// applymutation is the primary telling a secondary what to do, in serial order. Pad means fill [Offset, chunk end] with paddings instead of data
type ApplyMutationReq struct {
	Handle common.ChunkHandle
	Serial uint64
	DataID string
	Offset int64
	Pad    bool
}

//chunkserver -> master
//corrupt is a checksum failure being reported
//extendlease is a primary asking for more time , piggybacked on the heartbeat
//clone is re-replication
//LeaseExtended is the answer to ExtendLease

//master -> chunkserver:
//createChunk is sent when a chunk is alllocated, with its version starting at the initial value
//grantlease goes to the chosen primary. it carries the new version, TTL, and all secondary ke address
//updateversion goes to the secondaries

//⚠️⚠️⚠️TODO; The log-shipping and shadow-master messages for §5.1.3 are left out on purpose. ⚠️⚠️⚠️  done now

type ReplicateLogReq struct{ Record []byte }

type InstallStateReq struct{ State []byte }
