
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
struct HGraph<Graph>::BasicSearcher {
    static status_t visit(const GraphInterface& graph, InnerIdType current_node,
                          QueryContext& ctx) noexcept;

    template <typename Metric>
    static bool BatchQueryDistance(double* distances, const InnerIdType* ids, size_t count,
                                   QueryContext& ctx, Metric& metric) noexcept {
        for (size_t i = 0; i < count; ++i) {
            if (!metric.score(ctx.root.published_value_of(ids[i]), distances[i])) return false;
            ++ctx.scratch.telemetry.computed_distances;
        }
        return true;
    }

    template <typename Metric, typename Filter>
    static status_t search_impl(const GraphInterface& graph, Metric& distance_provider,
                                const InnerSearchParam& inner_search_param,
                                const Filter& filter, QueryContext& ctx) noexcept;
};

template <typename Graph>
status_t
HGraph<Graph>::BasicSearcher::visit(const GraphInterface& graph, InnerIdType current_node,
                                   QueryContext& ctx) noexcept {
    // Immutable rows need no lock. Size scratch from actual fan-out because
    // the configured degree can be much larger than the entire graph.
    auto neighbors = graph.GetNeighbors(ctx.root, current_node);
    auto& vl = ctx.scratch.visited;
    auto& to_be_visited_id = ctx.scratch.staged_ids;
    to_be_visited_id.clear();
    auto rc = vl.reserve(vl.size() + neighbors.size());
    if (failed(rc)) return rc;
    if (failed(rc = to_be_visited_id.reserve(neighbors.size()))) return rc;

    for (uint32_t i = 0; i < neighbors.size(); i++) {
        if (vl.insert(neighbors[i]) != membership_t::present_k) {
            to_be_visited_id.push_back_reserved(neighbors[i]);
        }
    }
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric, typename Filter>
status_t
HGraph<Graph>::BasicSearcher::search_impl(const GraphInterface& graph, Metric& distance_provider,
                                         const InnerSearchParam& inner_search_param,
                                         const Filter& filter, QueryContext& ctx) noexcept {
    auto* top_candidates = &ctx.candidates;
    auto* candidate_set = &ctx.frontier;
    auto& vl = ctx.scratch.visited;
    auto& to_be_visited_id = ctx.scratch.staged_ids;
    auto& line_dists = ctx.scratch.staged_distances;
    const auto ep = inner_search_param.ep;
    const auto ef = inner_search_param.ef;
    double dist;
    const auto check_func = [&](InnerIdType id) {
        auto row = ctx.root.at(id).value;
        return filter(id, *row.key, *row.value, dist);
    };

    // Keep an empty bucket even when the entry point has no edges.
    auto rc = vl.reserve(vl.size() + 2);
    if (failed(rc)) return rc;
    if (!distance_provider.score(ctx.root.published_value_of(ep), dist))
        return status_t::cancelled_k;
    ++ctx.scratch.telemetry.computed_distances;
    if (check_func(ep)) {
        top_candidates->Push(dist, ep);
    }
    if (failed(rc = candidate_set->values.reserve(1))) return rc;
    candidate_set->Push(-dist, ep);
    (void)vl.insert(ep);
    auto lower_bound =
        top_candidates->Empty() ? std::numeric_limits<double>::max() : top_candidates->Top().first;

    while (not candidate_set->Empty()) {
        if (!distance_provider.state.check(true)) return status_t::cancelled_k;
        if (-candidate_set->Top().first > lower_bound && top_candidates->Size() >= ef) {
            break;
        }
        const auto current_node_pair = candidate_set->Top();
        candidate_set->Pop();
        ++ctx.scratch.telemetry.visited_members;
        if (failed(rc = visit(graph, current_node_pair.second, ctx))) return rc;
        const auto count_no_visited = to_be_visited_id.size();
        // Reserve once for the whole batch. No heap operation in the inner
        // loop can allocate or leave a partially scored batch behind.
        if (failed(rc = candidate_set->values.reserve(candidate_set->Size() + count_no_visited)))
            return rc;
        if (failed(rc = line_dists.reserve(count_no_visited))) return rc;
        line_dists.resize_reserved(count_no_visited);
        if (!BatchQueryDistance(line_dists.data(), to_be_visited_id.data(), count_no_visited,
                                ctx, distance_provider))
            return status_t::cancelled_k;
        for (uint32_t i = 0; i < count_no_visited; ++i) {
            const auto id = to_be_visited_id[i];
            dist = line_dists[i];
            if (top_candidates->Size() < ef || lower_bound > dist) {
                candidate_set->Push(-dist, id);
                if (check_func(id)) {
                    // Evict in place to keep the allocation bounded by ef.
                    top_candidates->values.insert({id, dist}, ef);
                }
                if (not top_candidates->Empty()) {
                    lower_bound = top_candidates->Top().first;
                }
            } else if (lower_bound == dist) {
                // The engine may prefer a different primary key at this distance.
                (void)check_func(id);
            }
        }
    }
    return status_t::success_k;
}

}  // namespace vsag
