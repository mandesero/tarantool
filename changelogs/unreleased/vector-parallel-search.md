## feature/core

* Eligible autocommit `VECTOR` searches can run HNSW traversal in the
  worker pool with a consistent graph and tuple visibility. New searches
  see confirmed writes even while older MVCC readers retain previous
  versions. `index:stat().search.parallel` counts searches
  sent to the pool and `search.visibility_builds` counts full captures.
