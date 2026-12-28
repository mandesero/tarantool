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
HGraph<Graph>::HGraph(InnerIdType max_degree, InnerIdType ef_construct) noexcept
    : ef_construct_(ef_construct), bottom_graph_{0, max_degree}, route_graphs_{0, max_degree / 2} {
    mult_ = 1 / std::log(static_cast<double>(this->bottom_graph_.MaximumDegree()));
}

// A row starts with its height, then one count and that many IDs per layer.
template <typename Graph>
auto HGraph<Graph>::GraphInterface::GetNeighbors(const Root& root, InnerIdType id) const noexcept
    -> Links {
    auto row = root.links(id);
    assert(layer <= row[0]);
    row = row.subspan(1);
    for (InnerIdType i = 0; i < layer; ++i) row = row.subspan(1 + row[0]);
    return row.subspan(1, row[0]);
}

template <typename Graph>
status_t
HGraph<Graph>::AddContext::InsertNeighborsById(const GraphInterface& graph, InnerIdType id,
                                             Links neighbors) noexcept {
    // Forward lists are appended bottom first and staged with the payload.
    if (id == inner_id) {
        auto& forward = query.scratch.reverse_ids;
        auto rc = forward.reserve(forward.size() + 1 + neighbors.size());
        if (failed(rc)) return rc;
        forward.push_back_reserved(neighbors.size());
        for (auto neighbor : neighbors) forward.push_back_reserved(neighbor);
        return status_t::success_k;
    }

    // Update a single reverse list. Read the staged row to retain any changes
    // already made to this neighbor on other layers of the same insertion.
    auto row = staged.links(id);
    auto old = graph.GetNeighbors(staged, id);
    auto& links = query.scratch.hinted_ids;
    links.clear();
    auto rc = links.reserve(row.size() - old.size() + neighbors.size());
    if (failed(rc)) return rc;
    auto offset = old.data() - row.data();
    for (auto x : row.first(offset - 1)) links.push_back_reserved(x);
    links.push_back_reserved(neighbors.size());
    for (auto neighbor : neighbors) links.push_back_reserved(neighbor);
    for (auto x : row.subspan(offset + old.size())) links.push_back_reserved(x);
    return staged.stage_links(id, links);
}

}  // namespace vsag
