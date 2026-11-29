## feature/core

- Add experimental memtx VECTOR indexes on fixed-size embedding fields.
  Local and IProto SELECT support bounded NEIGHBOR, and local search accepts
  filters and can return distances. VECTOR read views pin immutable graph
  snapshots and the frozen primary index. A primary-key alter that requires
  rebuilding a dependent VECTOR index is rejected.
- Charge graph storage and cooperative rebuilds to memtx quota. Reuse
  slots once tuple versions are safe to collect. Expose memory, slot,
  search, and rebuild counters through `index:stat()`.
  The single-layer graph reports expanded nodes and traversal restarts.
  Search statistics expose computed distances and consumed budget units.
- Parallelize VECTOR rebuild and CREATE INDEX with bounded worker batches.
  TX revalidates each batch before publishing it.
