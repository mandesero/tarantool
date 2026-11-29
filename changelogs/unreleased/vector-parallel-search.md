## feature/core

* Eligible autocommit `VECTOR` searches can run HNSW traversal in the
  worker pool with a consistent graph and tuple visibility. Writes update
  visibility incrementally so eligible searches can continue to use the
  pool under write load. `index:stat().search.parallel` counts searches
  sent to the pool and `search.visibility_builds` counts full captures.
