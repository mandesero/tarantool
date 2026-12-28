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
template <typename Query, typename Metric, typename Filter>
status_t
HGraph<Graph>::KnnSearch(const Root& root, const Query& query, InnerIdType k, InnerIdType ef,
                         Metric& metric, Scratch& scratch, const Filter& filter) const noexcept {
    assert(k && k <= ef && ef <= root.size());
    metric.reset(query);
    QueryContext ctx{root, scratch};
    InnerSearchParam search_param;
    search_param.ep = this->entry_point_id_;
    search_param.topk = 1;
    search_param.ef = 1;

    // Full-width walks must score each slot only once. On narrower walks
    // the upper layers can route through every version, including hidden ones.
    auto allow_all = [](auto&&...) noexcept { return true; };
    auto first = ef == root.size() ? -1 : this->route_graphs_.size() - 1;
    for (auto i = first; i >= 0; --i) {
        auto* result = &ctx.candidates;
        auto rc = this->search_one_graph(
            this->route_graphs_[i], search_param, metric, ctx, allow_all, false);
        if (failed(rc)) return rc;
        if (!result->Empty()) {
            search_param.ep = result->Top().second;
        }
    }

    search_param.ef = std::max(ef, k);
    search_param.topk = k;
    auto rc = this->search_one_graph(this->bottom_graph_, search_param, metric, ctx, filter, true);
    if (failed(rc)) return rc;
    std::swap(scratch.results, scratch.admitted);
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric, typename Filter>
status_t
HGraph<Graph>::search_one_graph(const GraphInterface& graph, InnerSearchParam& search_param,
                                Metric& metric, QueryContext& ctx, const Filter& filter,
                                bool restart) noexcept {
    auto& visited = ctx.scratch.visited;
    auto* top_candidates = &ctx.candidates;
    visited.clear();
    ctx.scratch.frontier.clear();
    ctx.scratch.admitted.clear();
    auto capacity = std::min(search_param.ef, ctx.root.size());
    auto rc = ctx.scratch.admitted.reserve(capacity);
    if (failed(rc)) return rc;
    InnerIdType next = 0;
    for (;;) {
        rc = BasicSearcher::search_impl(graph, metric, search_param, filter, ctx);
        if (failed(rc)) return rc;
        // A filter or a recycled node can leave too few reachable results.
        // Only the bottom graph contains every ID. Preserve visited and the
        // result heap across components, and stop as soon as the heap fills.
        if (!restart || top_candidates->Size() == search_param.ef ||
            visited.size() == ctx.root.size())
            break;
        while (visited.contains(next)) {
            if (!metric.state.check(true)) return status_t::cancelled_k;
            ++next;
        }
        search_param.ep = next++;
        ++ctx.scratch.telemetry.restarts;
    }
    while (top_candidates->Size() > search_param.topk) {
        top_candidates->Pop();
    }
    return status_t::success_k;
}

}  // namespace vsag
