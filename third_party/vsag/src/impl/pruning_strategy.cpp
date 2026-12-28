
// Copyright 2024-present the vsag project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Modified by Tarantool for dense NSW on transactional graph snapshots.

namespace vsag {

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::select_edges_by_heuristic(DistHeap* edges, uint64_t max_size,
                                         AddContext& context, Metric& metric) noexcept {
    if (edges->Size() < max_size) {
        return status_t::success_k;
    }

    // The heap is already sorted closest first. Keep that order during
    // pruning, then drain the selected edges farthest first as in VSAG.
    constexpr double alpha = 1.0;
    auto& return_list = context.query.scratch.selected_neighbors;
    return_list.clear();
    auto rc = return_list.reserve(max_size);
    if (failed(rc)) return rc;
    for (const auto& current_pair : edges->values) {
        if (return_list.size() >= max_size) {
            break;
        }
        double float_query = current_pair.distance;
        metric.reset(context.value(current_pair.node_id));
        bool good = true;

        for (const auto& second_pair : return_list) {
            double curdist;
            if (!metric.score(context.value(second_pair.node_id), curdist))
                return status_t::cancelled_k;
            if (alpha * curdist < float_query) {
                good = false;
                break;
            }
        }
        if (good) {
            return_list.push_back_reserved(current_pair);
        }
    }

    // The surviving entries form a sorted subsequence.
    std::copy(return_list.begin(), return_list.end(), edges->values.data());
    edges->values.shrink(return_list.size());
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::build_forward_links(InnerIdType cur_c, DistHeap* top_candidates,
                                  const GraphInterface* graph, AddContext& context,
                                  Metric& metric) noexcept {
    const uint64_t max_size = graph->MaximumDegree();
    auto rc = select_edges_by_heuristic(top_candidates, max_size, context, metric);
    if (failed(rc)) return rc;
    assert(top_candidates->Size() <= max_size);

    auto& selected_neighbors_out = context.query.scratch.staged_ids;
    selected_neighbors_out.clear();
    if (failed(rc = selected_neighbors_out.reserve(top_candidates->Size()))) return rc;
    while (not top_candidates->Empty()) {
        selected_neighbors_out.push_back_reserved(top_candidates->Top().second);
        top_candidates->Pop();
    }
    return context.InsertNeighborsById(*graph, cur_c, selected_neighbors_out);
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::link_back_edges(InnerIdType cur_c, Links selected_neighbors,
                              const GraphInterface* graph, AddContext& context,
                              Metric& metric) noexcept {
    const uint64_t max_size = graph->MaximumDegree();
    for (auto selected_neighbor : selected_neighbors) {
        assert(selected_neighbor != cur_c);
        // A recycled slot can still have an inbound edge on this layer.
        auto old = graph->GetNeighbors(context.staged, selected_neighbor);
        if (std::find(old.begin(), old.end(), cur_c) != old.end()) continue;
        auto& neighbors = context.query.scratch.staged_ids;
        neighbors.clear();
        auto rc = neighbors.reserve(old.size() + 1);
        if (failed(rc)) return rc;
        for (auto id : old) neighbors.push_back_reserved(id);

        const uint64_t sz = neighbors.size();
        assert(sz <= max_size);
        if (sz < max_size) {
            neighbors.push_back_reserved(cur_c);
        } else {
            auto* candidates = &context.query.candidates;
            candidates->values.clear();
            if (failed(rc = candidates->values.reserve(sz + 1))) return rc;
            metric.reset(context.value(selected_neighbor));
            double d_max;
            if (!metric.score(context.value(cur_c), d_max)) return status_t::cancelled_k;
            for (uint64_t j = 0; j < sz; ++j) {
                double dist;
                if (!metric.score(context.value(neighbors[j]), dist)) return status_t::cancelled_k;
                candidates->Push(dist, neighbors[j]);
            }
            // Our sorted heap inserts before existing ties. Give the new
            // edge the same priority as an appended, then pruned, list.
            candidates->Push(d_max, cur_c);
            rc = select_edges_by_heuristic(candidates, max_size, context, metric);
            if (failed(rc)) return rc;
            neighbors.clear();
            while (not candidates->Empty()) {
                neighbors.push_back_reserved(candidates->Top().second);
                candidates->Pop();
            }
        }
        rc = context.InsertNeighborsById(*graph, selected_neighbor, neighbors);
        if (failed(rc)) return rc;
    }
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::mutually_connect_new_element(InnerIdType cur_c, DistHeap* top_candidates,
                                            const GraphInterface& graph, AddContext& context,
                                            Metric& metric) noexcept {
    auto& forward = context.query.scratch.reverse_ids;
    const auto start = forward.size() + 1;
    auto rc = build_forward_links(cur_c, top_candidates, &graph, context, metric);
    if (failed(rc)) return rc;
    // Reverse pruning reuses the selection scratch. The forward row remains
    // stable until the next layer is appended.
    Links selected_neighbors(forward.data() + start, forward.size() - start);
    return link_back_edges(cur_c, selected_neighbors, &graph, context, metric);
}

}  // namespace vsag
