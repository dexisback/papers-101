//holds the types and settings shared by the master and the chunkserver and the client .

package common

type ChunkHandle uint64 //id the master assigns to a chunk when it is created
type ChunkVersion uint64
type ServerAddr string
