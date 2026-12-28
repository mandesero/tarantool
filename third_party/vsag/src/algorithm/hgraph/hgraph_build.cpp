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

// The caller stages a copy of HGraph alongside the root. An unsuccessful
// Add discards both, including the draw from the level generator.
template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::Add(Graph& graph, InnerIdType inner_id, typename Graph::key_t key,
                   Value&& data, Metric& metric, Scratch& scratch) noexcept {
    auto root = graph.snapshot();
    auto staged = root;
    AddContext context{{root, scratch}, staged, inner_id, data};
    // The bottom graph is level -1 in HGraph and layer zero in a packed row.
    // Preserve a recycled slot's height because old links may still reach it.
    int level = inner_id < root.size() ? static_cast<int>(root.links(inner_id)[0]) - 1 :
                                        this->get_random_level() - 1;
    scratch.admitted.clear();
    scratch.reverse_ids.clear();
    auto rc = scratch.reverse_ids.push_back(level + 1);
    if (failed(rc)) return rc;

    rc = insert_one_logical_point(level, context, metric);
    if (failed(rc)) return rc;
    auto slot = staged.stage_node(inner_id, key, scratch.reverse_ids);
    if (failed(slot.status)) return slot.status;
    if (!metric.state.check(true)) return status_t::cancelled_k;
    *slot.value = std::move(data);
    graph.restore(staged);
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::insert_one_logical_point(int level, AddContext& context, Metric& metric) noexcept {
    const auto inner_id = context.inner_id;
    InnerSearchParam param;
    param.topk = 1;
    param.ep = this->entry_point_id_;
    param.ef = 1;
    auto rc = this->probe_graph_for_add(level, param, context, metric);
    if (failed(rc)) return rc;

    auto should_update_entry_point = context.query.root.size() == 0 || level >= route_graphs_.size();
    rc = this->publish_unique_to_bottom_graph(inner_id, &context.query.candidates, context, metric);
    if (failed(rc)) return rc;
    rc = this->publish_unique_to_route_graphs(level, inner_id, param, context, metric);
    if (failed(rc)) return rc;
    if (should_update_entry_point) {
        // The caller publishes this private entry point with the staged root.
        route_graphs_.count = level + 1;
        this->entry_point_id_ = inner_id;
    }
    return status_t::success_k;
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::search_graph_for_build(const GraphInterface& graph, InnerSearchParam& param,
                                      AddContext& context, Metric& metric) noexcept {
    // Exclude a recycled slot at admission. Removing it from the heap after
    // the search could discard the only candidate when the width is one.
    auto accept = [&](InnerIdType id, auto&&...) { return id != context.inner_id; };
    // Reverse pruning on the preceding layer may have changed the query.
    metric.reset(context.payload);
    return search_one_graph(graph, param, metric, context.query, accept, false);
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::probe_graph_for_add(int level, InnerSearchParam& param,
                                  AddContext& context, Metric& metric) const noexcept {
    auto* result = &context.query.candidates;
    auto allow_all = [](auto&&...) noexcept { return true; };
    metric.reset(context.payload);
    for (auto j = static_cast<int64_t>(this->route_graphs_.size()) - 1; j > level; --j) {
        auto rc = this->search_one_graph(route_graphs_[j], param, metric,
                                         context.query, allow_all, false);
        if (failed(rc)) return rc;
        if (not result->Empty()) {
            param.ep = result->Top().second;
        }
    }

    param.ef = this->ef_construct_;
    param.topk = ef_construct_;
    if (context.query.root.size() == 0) return status_t::success_k;
    return this->search_graph_for_build(bottom_graph_, param, context, metric);
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::publish_unique_to_bottom_graph(InnerIdType inner_id, DistHeap* neighbors,
                                             AddContext& context, Metric& metric) const noexcept {
    if (not neighbors->Empty()) {
        return mutually_connect_new_element(inner_id, neighbors, bottom_graph_, context, metric);
    }
    return context.InsertNeighborsById(bottom_graph_, inner_id, {});
}

template <typename Graph>
template <typename Metric>
status_t
HGraph<Graph>::publish_unique_to_route_graphs(int level, InnerIdType inner_id,
                                             InnerSearchParam& param, AddContext& context,
                                             Metric& metric) const noexcept {
    auto* filtered_result = &context.query.candidates;
    for (int64_t j = 0; j <= level; ++j) {
        auto graph = route_graphs_[j];
        if (j < route_graphs_.size()) {
            auto rc = this->search_graph_for_build(graph, param, context, metric);
            if (failed(rc)) return rc;
            if (not filtered_result->Empty()) {
                rc = mutually_connect_new_element(inner_id, filtered_result, graph, context, metric);
                if (failed(rc)) return rc;
                continue;
            }
        }
        auto rc = context.InsertNeighborsById(graph, inner_id, {});
        if (failed(rc)) return rc;
    }
    return status_t::success_k;
}

}  // namespace vsag
