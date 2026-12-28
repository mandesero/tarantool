/*
 * SPDX-License-Identifier: BSD-2-Clause
 *
 * Copyright 2026, Tarantool AUTHORS, please see AUTHORS file.
 */
#include "lib/ann/ann_backend.h"
#include "lib/ann/ann_hnsw.h"

#include "trivia/util.h"

#define UNIT_TAP_COMPATIBLE 1
#include "unit.h"
#include "ann_test_utils.h"

/** Both the live graph and pinned views use the same visibility rule. */
static bool
accept_all(uint64_t, const struct ann_vector *, void *)
{
	return true;
}

/** The point with label i is at (i, 0). */
static bool
find_point(const struct ann_backend_ops *ops, struct ann_backend *graph,
	   uint32_t label, struct ann_search_stats *stats = nullptr)
{
	struct ann_filter filter = {accept_all, nullptr};
	struct ann_search_control control = {};
	control.work_limit = UINT64_MAX;
	struct ann_search_opts opts = {};
	opts.candidate_limit = 1;
	opts.query_dimension = 2;
	opts.control = &control;
	opts.filter = &filter;
	opts.stats = stats;
	struct ann_candidate match;
	float query[] = {(float)label, 0};
	uint32_t count;
	return ops->search(graph, query, &opts, &match, &count) == ANN_OK &&
	       count == 1 && match.label == label && match.distance == 0;
}

static void
test_promotion(const struct ann_backend_ops *ops)
{
	header();
	plan(9);
	struct owner owner = {};
	struct ann_memory memory = owner_memory(&owner);
	struct ann_hnsw_config hnsw = {4, 16, 4};
	struct ann_config config = {2, ANN_L2, &hnsw};
	struct ann_backend *graph;
	fail_unless(ops->create(&config, &memory, &graph) == ANN_OK);

	/* Find a write that changes the entry point above a routing layer. */
	struct ann_backend_stats before, after;
	struct ann_change *change;
	float point[] = {0, 0};
	size_t allocations;
	uint32_t label;
	for (label = 1; label <= 4096; ++label) {
		point[0] = (float)label;
		ops->stat(graph, &before);
		fail_unless(prepare_insert(ops, graph, label, point, 2,
					   &change) == ANN_OK);
		size_t calls = owner.calls;
		fail_unless(ops->apply(change, nullptr) == ANN_OK);
		allocations = owner.calls - calls;
		ops->stat(graph, &after);
		if (before.graph_layers > 1 &&
		    after.graph_layers > before.graph_layers)
			break;
		ops->finish(change);
	}
	fail_unless(label <= 4096);
	ok(allocations > 0 && find_point(ops, graph, label),
	   "new entry point is searchable");
	struct ann_backend *view;
	fail_unless(ops->snapshot(graph, &memory, &view) == ANN_OK);
	size_t calls = owner.calls;
	ops->rollback(change);
	ops->finish(change);
	struct ann_backend_stats stats;
	ops->stat(graph, &stats);
	ok(calls == owner.calls && stats.graph_layers == before.graph_layers &&
	   !ops->contains(graph, label) && find_point(ops, graph, label - 1),
	   "rollback restores the old layers and entry without allocation");
	ops->stat(view, &stats);
	ok(stats.graph_layers == after.graph_layers &&
	   find_point(ops, view, label),
	   "a snapshot retains the rolled-back entry point");
	ops->destroy(view);

	/* Preparation may reserve capacity. Only fail allocations in apply. */
	size_t bytes = owner.bytes, blocks = owner.blocks;
	size_t i;
	for (i = 1; i <= allocations; ++i) {
		fail_unless(prepare_insert(ops, graph, label, point, 2,
					   &change) == ANN_OK);
		owner.fail_at = owner.calls + i;
		enum ann_status rc = ops->apply(change, nullptr);
		owner.fail_at = 0;
		calls = owner.calls;
		ops->rollback(change);
		ops->finish(change);
		ops->stat(graph, &stats);
		if (rc != ANN_OUT_OF_MEMORY || calls != owner.calls ||
		    stats.graph_layers != before.graph_layers ||
		    owner.bytes != bytes || owner.blocks != blocks ||
		    ops->contains(graph, label) ||
		    !find_point(ops, graph, label - 1))
			break;
	}
	ok(i > allocations, "promotion survives each allocation failure (%zu)",
	   allocations);
	fail_unless(insert(ops, graph, label, point) == ANN_OK);
	ops->stat(graph, &stats);
	is(stats.graph_layers, after.graph_layers,
	   "retry draws the same height after rollback and failed writes");

	fail_unless(ops->snapshot(graph, &memory, &view) == ANN_OK);
	fail_unless(ops->reclaim(graph, label) == ANN_OK);
	point[0] = (float)(label + 1);
	fail_unless(insert(ops, graph, label + 1, point) == ANN_OK);
	ops->stat(graph, &stats);
	uint64_t size;
	ok(ops->reclaimable(graph, &size) == 0 && size == label &&
	   stats.graph_layers == after.graph_layers,
	   "reusing the top slot preserves all routing layers");
	ok(find_point(ops, graph, label + 1) && !ops->contains(graph, label),
	   "writer finds the replacement");
	ops->destroy(graph);
	ok(find_point(ops, view, label),
	   "snapshot keeps its entry after slot reuse and writer destruction");
	ops->destroy(view);
	ok(owner_is_empty(&owner), "release all roots after promotion");
	check_plan();
	footer();
}

/** Stop after staging reverse links on both sides of a gap in the line. */
static void
test_interrupted_links(const struct ann_backend_ops *ops)
{
	header();
	plan(5);
	struct owner owner = {};
	struct ann_memory memory = owner_memory(&owner);
	struct ann_hnsw_config hnsw = {4, 16, 4};
	struct ann_config config = {2, ANN_L2, &hnsw};
	struct ann_backend *graph, *view;
	fail_unless(ops->create(&config, &memory, &graph) == ANN_OK);
	const uint32_t last = 256, gap = last / 2;
	for (uint32_t i = 1; i <= last; ++i) {
		if (i == gap)
			continue;
		float point[] = {(float)i, 0};
		fail_unless(insert(ops, graph, i, point) == ANN_OK);
	}
	fail_unless(ops->snapshot(graph, &memory, &view) == ANN_OK);
	auto intact = [&](struct ann_backend *root) {
		uint64_t size;
		return ops->reclaimable(root, &size) == 0 && size == last - 1 &&
		       find_point(ops, root, 1) &&
		       find_point(ops, root, last) &&
		       find_point(ops, root, gap - 1) &&
		       find_point(ops, root, gap + 1);
	};
	struct ann_change *change;
	float point[] = {(float)gap, 0};
	struct ann_search_control control = {};
	control.work_limit = UINT64_MAX;
	fail_unless(prepare_insert(ops, graph, gap, point, 2,
				   &change) == ANN_OK);
	fail_unless(ops->apply(change, &control) == ANN_OK);
	fail_unless(control.work_done > 1 && find_point(ops, graph, gap));
	ops->rollback(change);
	ops->finish(change);
	ok(intact(graph), "undo restores narrow routes across the gap");

	/* The final work unit guards publication of the staged rows. */
	size_t bytes = owner.bytes, blocks = owner.blocks;
	control.work_limit = control.work_done - 1;
	control.work_done = 0;
	fail_unless(prepare_insert(ops, graph, gap, point, 2,
				   &change) == ANN_OK);
	ok(ops->apply(change, &control) == ANN_WORK_LIMIT &&
	   control.work_done == control.work_limit && intact(graph) &&
	   !ops->contains(graph, gap), "late failure keeps the old routes");
	ops->rollback(change);
	ops->finish(change);
	ok(owner.bytes == bytes && owner.blocks == blocks && intact(graph),
	   "failed write releases all staged rows");
	fail_unless(insert(ops, graph, gap, point) == ANN_OK);
	ok(find_point(ops, graph, gap) && intact(view) &&
	   !find_point(ops, view, gap), "only the writer sees the retry");
	ops->destroy(graph);
	ops->destroy(view);
	ok(owner_is_empty(&owner), "release both roots after retry");
	check_plan();
	footer();
}

static void
test_routing(const struct ann_backend_ops *ops)
{
	header();
	plan(3);
	struct owner owner = {};
	struct ann_memory memory = owner_memory(&owner);
	struct ann_hnsw_config hnsw = {4, 16, 4};
	struct ann_config config = {2, ANN_L2, &hnsw};
	struct ann_backend *graph;
	fail_unless(ops->create(&config, &memory, &graph) == ANN_OK);
	const uint32_t size = 2048;
	for (uint32_t i = 1; i <= size; ++i) {
		float point[] = {(float)i, 0};
		fail_unless(insert(ops, graph, i, point) == ANN_OK);
	}
	/* A single entry on the bottom layer is far from at least one end. */
	struct ann_search_stats first = {}, last = {};
	ok(find_point(ops, graph, 1, &first) &&
	   find_point(ops, graph, size, &last),
	   "narrow searches reach both ends of the line");
	ok(first.computed_distances > 0 && last.computed_distances > 0 &&
	   first.computed_distances < size / 4 &&
	   last.computed_distances < size / 4,
	   "routing bypasses most bottom-layer nodes");
	ops->destroy(graph);
	ok(owner_is_empty(&owner), "release all routing layers");
	check_plan();
	footer();
}

/**
 * For positive collinear vectors every node prefers the largest one by
 * inner product. Pruning leaves some nodes without inbound links. An
 * exhaustive walk must still find the smallest vector for a negative query.
 */
static void
test_restarts(const struct ann_backend_ops *ops)
{
	header();
	plan(3);
	struct owner owner = {};
	struct ann_memory memory = owner_memory(&owner);
	struct ann_hnsw_config hnsw = {4, 8, 128};
	struct ann_config config = {2, ANN_IP, &hnsw};
	struct ann_backend *graph;
	fail_unless(ops->create(&config, &memory, &graph) == ANN_OK);
	for (uint32_t i = 128; i > 0; --i) {
		float point[] = {(float)i, 0};
		fail_unless(insert(ops, graph, i, point) == ANN_OK);
	}
	struct ann_search_control control = {};
	control.work_limit = UINT64_MAX;
	struct ann_search_stats stats = {};
	struct ann_search_opts opts = {};
	opts.candidate_limit = 1;
	opts.query_dimension = 2;
	opts.control = &control;
	opts.stats = &stats;
	float query[] = {-1, 0};
	struct ann_candidate match;
	uint32_t count;
	ok(ops->search(graph, query, &opts, &match, &count) == ANN_OK &&
	   count == 1 && match.label == 1 && match.distance == 2,
	   "full-width search finds the best inner product");
	ok(stats.computed_distances == 128 && stats.restarts > 0,
	   "restart without scoring any slot twice");
	ops->destroy(graph);
	ok(owner_is_empty(&owner), "release graph after restarts");
	check_plan();
	footer();
}

int
main(void)
{
	plan(4);
	const struct ann_backend_ops *ops = ann_backend_find("hgraph");
	fail_unless(ops != nullptr);
	test_promotion(ops);
	test_routing(ops);
	test_interrupted_links(ops);
	test_restarts(ops);
	return check_plan();
}
