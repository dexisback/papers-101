readme
checkpoint : master survives restarts now


---


remaining:
6: Checksums and scrubbing
7: Garbage collection, stale replicas, replica placement, re-replication and rebalancing
8: Snapshots and namespace locking
9: High availability: log replication and shadow masters
10: Diagnostics, benchmarks and chaos tests


---

what we do in 6: if a byte flips on one replica's disk, a client reading it gets an error instead of bad data, and it quietly reads from another replica. The scrubber also finds damage in chunks nobody reads. Either way, the next heartbeat tells the master, which stops sending clients to that copy. Right now the chunk is left with 2 replicas. Phase 7 brings it back to 3 by cloning a good copy and deleting the bad one.

what we do in 7:
