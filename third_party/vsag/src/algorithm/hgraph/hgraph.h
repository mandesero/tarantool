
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

#pragma once

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <limits>
#include <random>
#include <type_traits>
#include <utility>

#include <usearch/utilities/ram_tables.hpp>

namespace vsag {

using unum::usearch::utilities::failed;
using unum::usearch::utilities::membership_t;
using unum::usearch::utilities::status_t;

// The directory owns the rows. Only the routing state and generator need to
// accompany its root when taking a snapshot or restoring a savepoint.
template <typename Graph>
class HGraph {
    using InnerIdType = typename Graph::node_id_t;
    using Value = typename Graph::value_t;
    using Root = typename Graph::snapshot_t;
    using Scratch = typename Graph::traversal_context_t;
    using Links = unum::usearch::compat::span<const InnerIdType>;

    /// Sample a random level from the exponential distribution for a new node.
    int
    get_random_level() {
        std::uniform_real_distribution<double> distribution(0.0, 1.0);
        // Zero belongs to the distribution but log(0) cannot be cast to int.
        double u;
        do {
            u = distribution(level_generator_);
        } while (u == 0);
        double r = -std::log(u) * mult_;
        return static_cast<int>(r);
    }

    // Each row packs all layers. A route graph is a view of a single layer.
    struct GraphInterface {
        InnerIdType layer;
        InnerIdType degree;

        InnerIdType MaximumDegree() const noexcept { return degree; }
        Links GetNeighbors(const Root& root, InnerIdType id) const noexcept;
    };

    struct RouteGraphs {
        int64_t count;
        InnerIdType degree;

        int64_t size() const noexcept { return count; }
        GraphInterface operator[](int64_t i) const noexcept {
            return {static_cast<InnerIdType>(i + 1), degree};
        }
    };

    // VSAG uses max heaps with negative distances on the frontier. The
    // caller supplies a min heap there and a sorted buffer for the results
    // so that the visibility filter can look up tied versions by distance.
    template <typename Queue>
    struct DistanceHeap {
        Queue& values;

        static double priority(double distance) noexcept {
            if constexpr (std::is_same_v<Queue, typename Scratch::frontier_queue_t>)
                return -distance;
            return distance;
        }

        bool Empty() const noexcept { return values.empty(); }
        size_t Size() const noexcept { return values.size(); }
        std::pair<double, InnerIdType> Top() const noexcept {
            return {priority(values.top().distance), values.top().node_id};
        }
        void Pop() noexcept { values.pop(); }
        void Push(double dist, InnerIdType id) noexcept {
            values.insert_reserved({id, priority(dist)});
        }
    };

    using DistHeap = DistanceHeap<typename Scratch::results_array_t>;
    using Frontier = DistanceHeap<typename Scratch::frontier_queue_t>;

    struct InnerSearchParam {
        InnerIdType ep;
        InnerIdType ef;
        InnerIdType topk;
    };

    struct QueryContext {
        const Root& root;
        Scratch& scratch;
        DistHeap candidates{scratch.admitted};
        Frontier frontier{scratch.frontier};
    };

    struct AddContext {
        QueryContext query;
        Root& staged;
        InnerIdType inner_id;
        const Value& payload;

        const Value& value(InnerIdType id) const noexcept {
            return id == inner_id ? payload : query.root.published_value_of(id);
        }

        status_t InsertNeighborsById(const GraphInterface& graph, InnerIdType id,
                                     Links neighbors) noexcept;
    };

    struct BasicSearcher;

    template <typename Metric, typename Filter>
    static status_t search_one_graph(const GraphInterface& graph, InnerSearchParam& search_param,
                                     Metric& metric, QueryContext& ctx, const Filter& filter,
                                     bool restart) noexcept;

    template <typename Metric>
    status_t insert_one_logical_point(int level, AddContext& context, Metric& metric) noexcept;

    template <typename Metric>
    static status_t search_graph_for_build(const GraphInterface& graph, InnerSearchParam& param,
                                           AddContext& context, Metric& metric) noexcept;

    template <typename Metric>
    status_t probe_graph_for_add(int level, InnerSearchParam& param,
                                 AddContext& context, Metric& metric) const noexcept;

    template <typename Metric>
    static status_t select_edges_by_heuristic(DistHeap* edges, uint64_t max_size,
                                              AddContext& context, Metric& metric) noexcept;

    template <typename Metric>
    static status_t build_forward_links(InnerIdType cur_c, DistHeap* top_candidates,
                                       const GraphInterface* graph, AddContext& context,
                                       Metric& metric) noexcept;

    template <typename Metric>
    static status_t link_back_edges(InnerIdType cur_c, Links selected_neighbors,
                                    const GraphInterface* graph, AddContext& context,
                                    Metric& metric) noexcept;

    template <typename Metric>
    static status_t mutually_connect_new_element(InnerIdType cur_c, DistHeap* top_candidates,
                                                 const GraphInterface& graph, AddContext& context,
                                                 Metric& metric) noexcept;

    template <typename Metric>
    status_t publish_unique_to_bottom_graph(InnerIdType inner_id, DistHeap* neighbors,
                                             AddContext& context, Metric& metric) const noexcept;

    template <typename Metric>
    status_t publish_unique_to_route_graphs(int level, InnerIdType inner_id,
                                           InnerSearchParam& param, AddContext& context,
                                           Metric& metric) const noexcept;

    InnerIdType ef_construct_;
    GraphInterface bottom_graph_;
    RouteGraphs route_graphs_;
    // Specify the engine explicitly so the size of a savepoint is bounded.
    std::minstd_rand0 level_generator_{2021};
    double mult_{1.0};  // level multiplier (1/ln(max_degree))

    InnerIdType entry_point_id_{Graph::missing_k};

public:
    HGraph(InnerIdType max_degree, InnerIdType ef_construct) noexcept;
    InnerIdType layers() const noexcept { return route_graphs_.size() + 1; }

    template <typename Metric>
    status_t Add(Graph& graph, InnerIdType inner_id, typename Graph::key_t key,
                 Value&& data, Metric& metric, Scratch& scratch) noexcept;

    template <typename Query, typename Metric, typename Filter>
    status_t KnnSearch(const Root& root, const Query& query, InnerIdType k, InnerIdType ef,
                       Metric& metric, Scratch& scratch, const Filter& filter) const noexcept;
};
}  // namespace vsag

// The row, metric and visibility types are supplied by the ANN adapter.
#include "hgraph.cpp"
#include "../../impl/searcher/basic_searcher.cpp"
#include "../../impl/pruning_strategy.cpp"
#include "hgraph_search.cpp"
#include "hgraph_build.cpp"
