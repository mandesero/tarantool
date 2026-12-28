# VSAG HGraph

Configure Tarantool with `-DVECTOR_INDEX_BACKEND=hgraph` to use HGraph
for all memtx VECTOR indexes. The default is `usearch`. Both backends
use the same index definition and build graphs from tuples on recovery.
Changing the backend can change approximate search results.

The source is adapted from
[VSAG v1.1.0](https://github.com/antgroup/vsag/tree/v1.1.0)
at commit `e18db3eb05b645b26a122c34196bd1af58a1c778` under Apache 2.0.

Tarantool uses the dense NSW insertion and KNN search paths. The six
files keep their upstream paths. The local patch removes the index
factory, quantization, serialization and other unused modes. Include
`src/algorithm/hgraph/hgraph.h` in the ANN adapter. It includes the
implementation files to instantiate the graph, metric and filter types.

Insertion probes the graph in `probe_graph_for_add`, publishes the
bottom layer first and adds the routing layers in ascending order.
`build_forward_links` and `link_back_edges` use the same diversity
heuristic. The reverse pass measures distances from the existing
neighbor. Both insertion and KNN search call `BasicSearcher::search_impl`
to expand the closest candidate and score its unvisited neighbors.

Tarantool supplies the transactional row directory, scratch containers,
visibility predicate and distance functions. The adapter scores float32
coordinates in double precision. A sorted result buffer lets the adapter
look up candidates tied at the same distance during the walk. Buffer
growth and distance evaluation return errors to the caller so a memory
limit or cancellation can stop a write before publication.

Each row packs the links for all of its layers. Reusing a retired slot
preserves its height so inbound links remain valid. Writes stage the
entry point and level generator alongside the root. A failed write
publishes neither. Readers pin the root and its routing metadata together.

The bottom degree is twice the index connectivity. Each higher layer uses
the index connectivity. Tarantool accepts construction widths down to
the index connectivity, including widths below the bottom degree.

Searches descend with width one, then use the larger of the requested
result count and search width at the bottom.
Filtered walks can restart in disconnected components. A full-width walk
skips the upper layers and scores each physical slot once. Tarantool
breaks ties and collapses versions of the same result.
