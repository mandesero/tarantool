#include "memtx_vector.h"

#include <small/small.h>
#include <small/mempool.h>

#include "index.h"
#include "box.h"
#include "port.h"
#include "memtx_index.h"
#include "errinj.h"
#include "fiber.h"
#include "clock.h"
#include "coio_task.h"
#include "cfg.h"
#include "trivia/util.h"

#include "tuple.h"
#include "txn.h"
#include "memtx_tx.h"
#include "space.h"
#include "schema.h"
#include "memtx_engine.h"
#include "ann_memory.h"
#include "ann_tuple_map.h"
#include "small/rlist.h"
#include "info/info.h"
#include "error.h"
#include "mp_embedding.h"
#include "lib/ann/ann_numeric.h"
#include "lib/ann/ann_backend.h"
#include "lib/ann/ann_vector.h"
#include "lib/ann/ann_hnsw.h"
#include "lib/ann/ann_usearch.h"

#include <cfenv>
#include <cmath>

struct vector_search_page;

/** A memtx secondary index backed by one ANN graph. */
struct memtx_vector_index {
	/** Generic index interface. */
	struct index base;
	/** Number of scalar coordinates in each vector. */
	unsigned dimension;
	/** Numeric distance function configured for this index. */
	enum ann_metric metric;
	/** All generation allocators, including ones pinned by read views. */
	struct rlist generations;
	/** Read-view headers charged separately from shared graph pages. */
	struct rlist read_views;
	/** All backend allocations are charged to the memtx quota. */
	struct ann_quota_memory *memory_owner;
	/** Private generation being built or reclaimed, if any. */
	struct ann_quota_memory *transient_memory;
	/** Tuple bindings and embedding groups independent of generations. */
	struct ann_quota_memory common_memory;
	/** Coordinates shared by current and transient generations. */
	struct ann_quota_memory vector_memory;
	/** Unused quota reserved for the next maintenance pass. */
	struct ann_quota_memory maintenance;
	/** Group registry with reusable labels. */
	struct ann_tuple_map groups;
	/** Private graph receiving concurrent DML during rebuild. */
	struct ann_backend *builder;
	/** New groups admitted during this rebuild. */
	uint32_t builder_inserts;
	/** Bound on concurrent graph growth while migrating initial groups. */
	uint32_t builder_insert_limit;
	/** Peak embedding count required by retained tuple versions. */
	uint64_t embedding_peak;
	/** Background maintenance worker holding an index reference. */
	struct fiber *gc_fiber;
	/** Primary-index replacement used only during the next DML call. */
	struct tuple *replace_source;
	/** The next DML call stages a new, unconfirmed MVCC tuple. */
	bool replace_unconfirmed;
	/** Completed maintenance passes. */
	uint64_t rebuilds;
	/** Failed maintenance passes. */
	uint64_t rebuild_errors;
	/** Operations selected for both index generations. */
	const struct ann_backend_ops *ops;
	/** Current ANN graph generation. */
	struct ann_backend *backend;
	/** Stable labels and retained tuple addresses. */
	struct ann_tuple_map tuples;
	/** Process-local identifier of the active graph generation. */
	uint64_t generation;
	/** Cumulative local search requests. */
	uint64_t search_requests;
	/** Cumulative searches dispatched to the worker pool. */
	uint64_t search_parallel;
	/** Root of the visibility map shared with worker searches. */
	struct vector_search_page *search_cache;
	/** Primary key field captured by the visibility map. */
	uint32_t search_cache_fieldno;
	/** Whether the initial capture completed, even for an empty index. */
	bool search_cache_ready;
	/** Whether an incremental update failed and disabled the map. */
	bool search_cache_disabled;
	/** Physical MVCC inserts whose statement has not finished yet. */
	uint32_t search_pending_inserts;
	/** Eligible reads since the last attempt to initialize the map. */
	unsigned search_cache_reads;
	/** Cumulative initial visibility captures. */
	uint64_t search_cache_builds;
	/** Cumulative failed local search requests. */
	uint64_t search_errors;
	/** Cumulative request-deadline expirations. */
	uint64_t search_timeouts;
	/** Cumulative time in admitted local searches, including failures. */
	uint64_t search_duration_ns;
	/** Cumulative candidates scored by searches. */
	uint64_t visited_candidates;
	/** Cumulative budget units spent in searches. */
	uint64_t search_work;
	/** Cumulative adjacency lists expanded by searches. */
	uint64_t expanded_nodes;
	/** Cumulative reseedings after the search frontier emptied. */
	uint64_t search_restarts;
	/** Cumulative predicate rejections, including visibility. */
	uint64_t filtered_candidates;
	/** Estimated peak temporary bytes allocated by this layer. */
	uint64_t temporary_peak;
};

/** A generation allocator survives rebuild while a snapshot retains it. */
struct vector_generation_memory {
	/** Stable allocator context stored in graph and persistent pages. */
	struct ann_quota_memory base;
	/** Link in the owning index's generation list. */
	struct rlist link;
	/** Current or transient generation and read-view references. */
	uint32_t refs;
};

/** Frozen backend with a storage-lifetime and quota pin. */
struct memtx_vector_snapshot {
	/** Index pin keeps borrowed coordinate allocator contexts alive. */
	struct memtx_vector_index *index;
	/** Snapshot metadata allocator. */
	struct ann_quota_memory memory;
	/** Allocator of graph pages shared with the source. */
	struct ann_quota_memory *source_memory;
	/** Immutable backend; each search uses its own temporary context. */
	struct ann_backend *backend;
	/** Link used for index memory statistics. */
	struct rlist link;
};

static struct ann_quota_memory *
vector_generation_new(struct memtx_vector_index *index, struct quota *quota)
{
	auto *owner = (struct vector_generation_memory *)
		xcalloc(1, sizeof(struct vector_generation_memory));
	ann_quota_memory_create(&owner->base, quota);
	owner->refs = 1;
	rlist_add_tail_entry(&index->generations, owner, link);
	return &owner->base;
}

/** Views keep allocator contexts alive after the generation is retired. */
static void
vector_generation_unref(struct ann_quota_memory *memory)
{
	auto *owner = (struct vector_generation_memory *)memory;
	if (--owner->refs != 0)
		return;
	assert(memory->blocks == 0 && memory->reserved == 0);
	rlist_del_entry(owner, link);
	free(owner);
}

/** Count each retained generation once, irrespective of snapshot count. */
static uint64_t
vector_snapshot_bytes(struct memtx_vector_index *index)
{
	uint64_t bytes = 0;
	struct vector_generation_memory *owner;
	rlist_foreach_entry(owner, &index->generations, link) {
		if (&owner->base != index->memory_owner &&
		    &owner->base != index->transient_memory)
			bytes += owner->base.bytes;
	}
	struct memtx_vector_snapshot *view;
	rlist_foreach_entry(view, &index->read_views, link)
		bytes += view->memory.bytes;
	return bytes;
}

/** TX-thread-local monotonic diagnostic generation counter. */
static uint64_t vector_generation_next;

/** One immutable embedding shared by versions of the same primary key. */
struct vector_group {
	/** Versions retaining this embedding, including rollback versions. */
	struct rlist versions;
	/** Coordinates shared with both graph generations. */
	struct ann_vector *vector;
	/** Recyclable storage label, independent of a graph slot. */
	uint64_t label;
	/** Number of bindings not explicitly retired by rollback or DML. */
	uint32_t live_count;
};

/** A tuple version remains independently visible after vector sharing. */
struct vector_binding {
	/** Link in the embedding's version list. */
	struct rlist link;
	/** Referenced tuple version. */
	struct tuple *tuple;
	/** Immutable embedding of this version. */
	struct vector_group *group;
	/** Whether this version participates in visibility checks. */
	bool live;
	/** Visible to autocommit readers independently of older read views. */
	bool confirmed;
};

/** DML and rollback can omit either side of a tuple replacement. */
static struct vector_binding *
vector_binding_find(struct memtx_vector_index *index, struct tuple *tuple)
{
	if (tuple == NULL)
		return NULL;
	uint64_t label = ann_tuple_map_find(&index->tuples, tuple);
	return label == 0 ? NULL :
		(struct vector_binding *)index->tuples.values[label - 1];
}

static struct vector_group *
vector_group_get(struct memtx_vector_index *index, uint64_t label)
{
	return (struct vector_group *)ann_tuple_map_get(&index->groups, label);
}

/** Visibility is shared while each generation keeps its own graph slots. */
static void
vector_group_set_live(struct memtx_vector_index *index,
		      struct vector_group *group)
{
	index->ops->set_live(index->backend, group->label,
				group->live_count != 0);
	if (index->builder != NULL &&
	    index->ops->contains(index->builder, group->label))
		index->ops->set_live(index->builder, group->label,
					group->live_count != 0);
}

/** Refresh one group after changing its bindings. */
static void
vector_search_update(struct memtx_vector_index *index,
		     const struct vector_group *group, bool removed);

/** A retired version cannot hide another version sharing its embedding. */
static bool
vector_binding_change_live(struct memtx_vector_index *index,
			   struct vector_binding *binding, bool live)
{
	if (binding->live == live)
		return false;
	binding->live = live;
	if (live)
		++binding->group->live_count;
	else
		--binding->group->live_count;
	vector_group_set_live(index, binding->group);
	return true;
}

/** Publish the updated binding state to future searches. */
static void
vector_binding_set_live(struct memtx_vector_index *index,
			struct vector_binding *binding, bool live)
{
	if (vector_binding_change_live(index, binding, live))
		vector_search_update(index, binding->group, false);
}

/** Background maintenance holds the index until private cleanup completes. */
static int
vector_auto_rebuild_f(va_list ap);

/** Schedule without yielding in a statement rollback or story GC. */
static void
vector_schedule_rebuild(struct memtx_vector_index *index)
{
	if (!box_is_configured() || index->gc_fiber != NULL ||
	    index->transient_memory != NULL)
		return;
	/* Online DDL also collects obsolete bindings in unpublished indexes. */
	struct index_def *def = index->base.def;
	struct space *space = space_by_id(def->space_id);
	if (space == NULL || space_index(space, def->iid) != &index->base)
		return;
	uint64_t size;
	uint64_t garbage = index->ops->reclaimable(index->backend, &size);
	if (garbage < 64 || garbage * 4 < size)
		return;
	struct fiber *worker =
		fiber_new_system("vector.gc", vector_auto_rebuild_f);
	if (worker == NULL) {
		diag_clear(diag_get());
		return;
	}
	index_ref(&index->base);
	index->gc_fiber = worker;
	fiber_set_ctx(worker, index);
	fiber_wakeup(worker);
}

/** Keep maintenance headroom outside the quota available to user writes. */
static bool
vector_reserve_maintenance(struct memtx_vector_index *index)
{
	uint64_t size;
	uint64_t reusable = index->ops->reclaimable(index->backend, &size);
	uint64_t peak = MAX(index->embedding_peak,
			    (uint64_t)index->groups.live_count + 1);
	uint64_t limit = 2 * peak + 64;
	if (reusable == 0 && size >= limit) {
		vector_schedule_rebuild(index);
		return false;
	}
	if (index->builder != NULL) {
		reusable = index->ops->reclaimable(index->builder, &size);
		return (reusable != 0 || size < limit) &&
		       index->builder_inserts < index->builder_insert_limit;
	}
	size_t charged = index->memory_owner->charged;
	if (charged > (QUOTA_MAX - 65536) / 4)
		return false;
	return ann_quota_memory_reserve(&index->maintenance,
					charged * 4 + 65536);
}

/** Resolve a graph node to its own visible tuple, not its latest payload. */
static struct tuple *
vector_visible_tuple(struct vector_index_filter_ctx *filter, uint64_t label);

/** Read context shared by the ANN candidate predicate. */
struct vector_index_filter_ctx {
	/** Index whose label map is read. */
	struct memtx_vector_index *index;
	/** Space needed for memtx version clarification. */
	struct space *space;
	/** Transaction whose visible version is selected. */
	struct txn *txn;
	/** Shared search budget, including version-list traversal. */
	struct ann_search_control *control;
	/** First budget failure detected inside a predicate. */
	enum ann_status status;
	/** Optional one-based unsigned field number. */
	uint32_t fieldno;
	/** Sorted membership set, owned by the fiber region. */
	const uint64_t *values;
	/** Number of membership values. */
	uint32_t value_count;
};

static struct tuple *
vector_visible_tuple(struct vector_index_filter_ctx *filter, uint64_t label)
{
	struct vector_group *group = vector_group_get(filter->index, label);
	if (group == NULL)
		return NULL;
	struct vector_binding *binding;
	rlist_foreach_entry(binding, &group->versions, link) {
		filter->status = ann_search_control_step(filter->control);
		if (filter->status != ANN_OK)
			return NULL;
		if (!binding->live)
			continue;
		struct tuple *visible = memtx_tx_tuple_clarify(
			filter->txn, filter->space, &filter->index->base,
			binding->tuple);
		if (visible == binding->tuple)
			return visible;
	}
	return NULL;
}

/** Test the unsigned membership set used during HNSW admission. */
static bool
vector_index_field_matches(const struct vector_index_filter_ctx *filter,
			   const char *field)
{
	if (field == NULL || mp_typeof(*field) != MP_UINT)
		return false;
	uint64_t value = mp_decode_uint(&field);
	uint32_t lo = 0, hi = filter->value_count;
	while (lo < hi) {
		uint32_t mid = lo + (hi - lo) / 2;
		if (filter->values[mid] < value)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo < filter->value_count && filter->values[lo] == value;
}

/** Apply visibility and the optional unsigned-field predicate. */
static bool
vector_index_filter(uint64_t label, const struct ann_vector *vector, void *ctx)
{
	(void)vector;
	struct vector_index_filter_ctx *filter =
		(struct vector_index_filter_ctx *)ctx;
	struct tuple *tuple = vector_visible_tuple(filter, label);
	bool accepted = tuple != NULL;
	if (accepted && filter->fieldno != 0) {
		const char *field = tuple_field(tuple, filter->fieldno - 1);
		accepted = vector_index_field_matches(filter, field);
	}
	filter->index->filtered_candidates += !accepted;
	return accepted;
}

static int
vector_u64_compare(const void *left, const void *right)
{
	uint64_t a = *(const uint64_t *)left;
	uint64_t b = *(const uint64_t *)right;
	return (a > b) - (a < b);
}

/** Report a backend failure through the Tarantool diagnostic area. */
static int
vector_index_diag(enum ann_status status, const char *what)
{
	if (status == ANN_OK)
		return 0;
	if (status == ANN_OUT_OF_MEMORY) {
		diag_set(OutOfMemory, 0, "vector index", what);
	} else if (status == ANN_TIMEOUT) {
		if (box_check_slice() == 0)
			diag_set(ClientError, ER_VECTOR_TIMEOUT);
	} else if (status == ANN_WORK_LIMIT) {
		diag_set(ClientError, ER_VECTOR_WORK_LIMIT);
	} else if (status == ANN_INVALID) {
		diag_set(ClientError, ER_VECTOR_INVALID);
	} else if (status == ANN_STOPPED) {
		diag_set(FiberIsCancelled);
	} else {
		diag_set(IllegalParams,
			 tt_sprintf("vector index: %s: status %d", what,
				    (int)status));
	}
	return -1;
}

/** Read the system monotonic clock rather than the cached event-loop time. */
static uint64_t
vector_index_now_ns(void *ctx)
{
	(void)ctx;
	return clock_monotonic64();
}

/** Apply the query deadline to work done outside the ANN backend. */
static int
vector_index_check_deadline(uint64_t deadline)
{
	if (vector_index_now_ns(NULL) < deadline)
		return 0;
	diag_set(ClientError, ER_VECTOR_TIMEOUT);
	return -1;
}

/** Cancellation is safe to check in a USearch noexcept traversal. */
static bool
vector_index_should_stop(void *ctx)
{
	(void)ctx;
	return fiber_is_cancelled();
}

/** Return the current TX fiber slice deadline, if any. */
static uint64_t
vector_index_slice_deadline(void)
{
	/* Recovery can rebuild an index for longer than a client slice. */
	if (!box_is_configured())
		return 0;
	double deadline = cord()->call_time + cord()->slice.err;
	if (std::isfinite(deadline) && deadline > 0 &&
	    deadline < (double)UINT64_MAX / 1000000000.0)
		return (uint64_t)(deadline * 1000000000.0);
	return 0;
}

/** Bound client ANN work by the current fiber slice. */
static struct ann_search_control
vector_index_control(void)
{
	struct ann_search_control control = {};
	control.deadline_ns = vector_index_slice_deadline();
	control.work_limit = 1ULL << 32;
	control.now_ns = vector_index_now_ns;
	control.should_stop = vector_index_should_stop;
	return control;
}

static int
memtx_vector_index_get_internal(struct index *base, const char *key,
				uint32_t part_count, struct tuple **result,
			       bool is_rw)
{
	(void)base;
	(void)key;
	(void)part_count;
	(void)result;
	(void)is_rw;
	diag_set(ClientError, ER_VECTOR_UNSUPPORTED);
	return -1;
}

static struct iterator *
memtx_vector_index_create_iterator(struct index *base, enum iterator_type type,
				   const char *key, uint32_t part_count,
				  const char *pos)
{
	(void)base;
	(void)type;
	(void)key;
	(void)part_count;
	(void)pos;
	diag_set(ClientError, ER_VECTOR_UNSUPPORTED);
	return NULL;
}

/** VECTOR has no stable positional continuation under concurrent writes. */
static struct iterator *
memtx_vector_index_create_iterator_with_offset(
	struct index *base, enum iterator_type type, const char *key,
	uint32_t part_count, const char *pos, uint32_t offset)
{
	(void)offset;
	return memtx_vector_index_create_iterator(base, type, key,
						  part_count, pos);
}

int
memtx_vector_compare_candidates(const struct ann_candidate *a,
				const struct ann_candidate *b, void *key_def)
{
	/*
	 * A coordinate owner may precede the visible tuple, but coordinates
	 * are shared only among tuples with the same primary key.
	 */
	auto *left = (struct tuple *)ann_vector_owner(a->vector);
	auto *right = (struct tuple *)ann_vector_owner(b->vector);
	return tuple_compare(left, HINT_NONE, right, HINT_NONE,
			     (struct key_def *)key_def);
}

/** Visibility and primary key frozen on TX for one indexed embedding. */
struct vector_search_entry {
	/** Distinguishes a reclaimed graph node from a reused label. */
	const struct ann_vector *vector;
	/** Visible version, if any. Its lifetime is pinned on TX. */
	struct tuple *tuple;
	/** Immutable MessagePack array for unsigned field filters. */
	const char *data;
	/** Primary key used by ordered HNSW admission. */
	uint64_t key;
	/** Number of bindings the synchronous predicate would examine. */
	uint32_t work;
	/** Whether this version needs a pin in addition to the graph. */
	bool extra_ref;
};

/** Each level consumes six bits of the zero-based graph label. */
enum {
	VECTOR_SEARCH_RADIX_BITS = 6,
	VECTOR_SEARCH_RADIX_SIZE = 1 << VECTOR_SEARCH_RADIX_BITS,
	VECTOR_SEARCH_RADIX_MASK = VECTOR_SEARCH_RADIX_SIZE - 1,
};

/** A worker pins the root; TX copies shared pages before changing them. */
struct vector_search_page {
	/** References from a parent, the index, or a pinned reader. TX only. */
	uint32_t refs;
	/** Distance to a leaf. */
	uint8_t level;
};

/** Children of a non-leaf visibility page. */
struct vector_search_branch {
	/** Common page header. */
	struct vector_search_page page;
	/** Child at each radix digit. */
	struct vector_search_page *children[VECTOR_SEARCH_RADIX_SIZE];
};

/** Visibility for a contiguous range of graph labels. */
struct vector_search_leaf {
	/** Common page header. */
	struct vector_search_page page;
	/** Entries in label order. */
	struct vector_search_entry entries[VECTOR_SEARCH_RADIX_SIZE];
};

/** Number of bytes charged for a visibility page. */
static size_t
vector_search_page_size(unsigned level)
{
	return level == 0 ? sizeof(struct vector_search_leaf) :
			    sizeof(struct vector_search_branch);
}

/** The graph pins coordinate owners; leaves pin any other visible tuples. */
static void
vector_search_page_unref(struct ann_memory *memory,
			 struct vector_search_page *page)
{
	if (page == NULL || --page->refs != 0)
		return;
	if (page->level == 0) {
		auto *leaf = (struct vector_search_leaf *)page;
		for (const auto &entry : leaf->entries) {
			if (entry.extra_ref)
				tuple_unref(entry.tuple);
		}
	} else {
		auto *branch = (struct vector_search_branch *)page;
		for (auto *child : branch->children)
			vector_search_page_unref(memory, child);
	}
	memory->free(memory->ctx, page, vector_search_page_size(page->level));
}

/** Allocate an empty page or take independent ownership of its contents. */
static struct vector_search_page *
vector_search_page_new(struct ann_memory *memory, unsigned level,
		       const struct vector_search_page *source)
{
	ERROR_INJECT(ERRINJ_VECTOR_SEARCH_CACHE_OOM, { return NULL; });
	size_t size = vector_search_page_size(level);
	auto *page = (struct vector_search_page *)
		memory->alloc(memory->ctx, size);
	if (page == NULL)
		return NULL;
	if (source == NULL) {
		memset(page, 0, size);
	} else {
		memcpy(page, source, size);
		if (level == 0) {
			auto *leaf = (struct vector_search_leaf *)page;
			for (const auto &entry : leaf->entries) {
				if (entry.extra_ref)
					tuple_ref(entry.tuple);
			}
		} else {
			auto *branch = (struct vector_search_branch *)page;
			for (auto *child : branch->children) {
				if (child != NULL)
					++child->refs;
			}
		}
	}
	page->refs = 1;
	page->level = level;
	return page;
}

/** Test the root's coverage without overflowing at the largest label. */
static bool
vector_search_page_covers(unsigned level, uint32_t label)
{
	unsigned width = (level + 1) * VECTOR_SEARCH_RADIX_BITS;
	return ((uint64_t)label >> width) == 0;
}

/** Find the child covering this label within its parent. */
static unsigned
vector_search_digit(unsigned level, uint32_t label)
{
	return (label >> (level * VECTOR_SEARCH_RADIX_BITS)) &
	       VECTOR_SEARCH_RADIX_MASK;
}

/** Copy only the shared path leading to the entry being changed. */
static bool
vector_search_map_set(struct ann_memory *memory,
		      struct vector_search_page **root, uint32_t label,
		      const struct vector_search_entry &value)
{
	unsigned level = *root == NULL ? 0 : (*root)->level;
	for (; !vector_search_page_covers(level, label); ++level) {
		if (*root == NULL)
			continue;
		struct vector_search_page *parent =
			vector_search_page_new(memory, level + 1, NULL);
		if (parent == NULL)
			return false;
		((struct vector_search_branch *)parent)->children[0] = *root;
		*root = parent;
	}
	struct vector_search_page **slot = root;
	for (;; --level) {
		if (*slot == NULL || (*slot)->refs > 1) {
			struct vector_search_page *page =
				vector_search_page_new(memory, level, *slot);
			if (page == NULL)
				return false;
			vector_search_page_unref(memory, *slot);
			*slot = page;
		}
		unsigned digit = vector_search_digit(level, label);
		if (level == 0) {
			auto *leaf = (struct vector_search_leaf *)*slot;
			auto *entry = &leaf->entries[digit];
			if (value.extra_ref)
				tuple_ref(value.tuple);
			if (entry->extra_ref)
				tuple_unref(entry->tuple);
			*entry = value;
			return true;
		}
		slot = &((struct vector_search_branch *)*slot)->children[digit];
	}
}

/** Capture admission and the work up to the first visible binding. */
static bool
vector_search_capture(const struct vector_group *group, uint32_t fieldno,
		      struct vector_search_entry *entry, uint32_t *visits,
		      uint64_t deadline)
{
	/*
	 * On the initial capture, include bindings behind the visible one.
	 * An unpublished index may have missed their commit notifications.
	 */
	bool initialize = visits != NULL && memtx_tx_manager_use_mvcc_engine;
	entry->vector = group->vector;
	struct vector_binding *binding;
	rlist_foreach_entry(binding, &group->versions, link) {
		if (visits != NULL && (++*visits & 1023) == 0 &&
		    vector_index_now_ns(NULL) >= deadline)
			return false;
		if (initialize) {
			binding->confirmed =
				memtx_tx_tuple_is_confirmed(binding->tuple);
			if (entry->tuple != NULL)
				continue;
		}
		++entry->work;
		if (!binding->live || !binding->confirmed)
			continue;
		struct tuple *tuple = binding->tuple;
		const char *field = tuple_field(tuple, fieldno);
		if (field == NULL || mp_typeof(*field) != MP_UINT)
			return false;
		entry->tuple = tuple;
		entry->data = tuple_data(tuple);
		entry->key = mp_decode_uint(&field);
		entry->extra_ref = tuple != ann_vector_owner(group->vector);
		if (!initialize)
			break;
	}
	return true;
}

/** Release the index's reference while keeping any worker roots alive. */
static void
vector_search_cache_reset(struct memtx_vector_index *index)
{
	vector_search_page_unref(&index->groups.memory, index->search_cache);
	index->search_cache = NULL;
	index->search_cache_ready = false;
	index->search_cache_disabled = false;
	index->search_cache_reads = 0;
}

static void
vector_search_update(struct memtx_vector_index *index,
		     const struct vector_group *group, bool removed)
{
	if (!index->search_cache_ready)
		return;
	struct vector_search_entry entry = {};
	uint32_t fieldno = index->search_cache_fieldno;
	if ((removed || vector_search_capture(group, fieldno, &entry,
					      NULL, 0)) &&
	    vector_search_map_set(&index->groups.memory, &index->search_cache,
				  group->label - 1, entry))
		return;
	/*
	 * The cache is optional. Writes and undo must be able to finish even
	 * if the worker map cannot be updated. Existing pins keep their root.
	 */
	vector_search_cache_reset(index);
	index->search_cache_disabled = true;
}

/** Capture the index once, then maintain it incrementally on TX. */
static bool
vector_search_cache_build(struct memtx_vector_index *index, uint64_t deadline)
{
	uint32_t visits = 0;
	for (uint32_t i = 0; i < index->groups.count; ++i) {
		if ((i & 1023) == 0 && vector_index_now_ns(NULL) >= deadline)
			goto fail;
		struct vector_group *group =
			vector_group_get(index, (uint64_t)i + 1);
		if (group == NULL)
			continue;
		struct vector_search_entry entry = {};
		if (!vector_search_capture(group, index->search_cache_fieldno,
					   &entry, &visits, deadline) ||
		    !vector_search_map_set(&index->groups.memory,
					   &index->search_cache, i, entry))
			goto fail;
	}
	index->search_cache_ready = true;
	++index->search_cache_builds;
	return true;
fail:
	vector_search_cache_reset(index);
	return false;
}

/** A queued request can be detached before a worker borrows its job. */
struct vector_search_request {
	/** EIO work and completion callbacks. */
	struct coio_task task;
	/** Job to process, or NULL if detached before the worker started. */
	struct vector_search_job *job;
	/** Claimed atomically by either the worker or the waiting TX. */
	bool claimed;
};

/** Inputs, results and pins remain valid after the requester stops waiting. */
struct vector_search_job {
	/** EIO request before submission and while pending. */
	struct vector_search_request *request;
	/** Waiting TX fiber, or NULL if cleanup was handed off. */
	struct fiber *fiber;
	/** Queue of completed jobs relinquished by their requester. */
	struct rlist in_gc;
	/** Allocation size including the trailing buffers. */
	size_t size;
	/** Graph root pinned together with visibility on TX. */
	struct memtx_vector_snapshot *view;
	/** Frozen admission data. */
	struct vector_search_page *cache;
	/** Canonical query coordinates. */
	const float *query;
	/** Worker-private options. */
	struct ann_search_opts opts;
	/** Work and time budget for the pinned graph. */
	struct ann_search_control control;
	/** Predicate used for worker admission. */
	struct ann_filter predicate;
	/** Search width and stable result ordering. */
	struct ann_hnsw_search_opts algorithm;
	/** Worker traversal counters. */
	struct ann_search_stats stats;
	/** Worker result buffer. */
	struct ann_candidate *out;
	/** Number of rows written to the result buffer. */
	uint32_t count;
	/** Optional field membership in the trailing buffer. */
	struct vector_index_filter_ctx filter;
	/** Failure from checking a frozen binding. */
	enum ann_status filter_status;
	/** Rejections by the frozen predicate. */
	uint64_t filtered;
	/** Caller rounding mode and floating-point controls at dispatch. */
	fenv_t environment;
	/** Worker traversal status. */
	enum ann_status status;
	/** Cancellation written on TX and polled by the worker. */
	bool cancelled;
	/** Completion observed only by TX. */
	bool done;
};

/** A reclaimed row can still route searches through the frozen graph. */
static const struct vector_search_entry *
vector_search_entry(const struct vector_search_job *job, uint64_t label,
		    const struct ann_vector *vector)
{
	assert(label != 0 && label <= UINT32_MAX);
	const struct vector_search_page *page = job->cache;
	uint32_t offset = label - 1;
	if (page == NULL || !vector_search_page_covers(page->level, offset))
		return NULL;
	while (page->level != 0) {
		auto *branch = (const struct vector_search_branch *)page;
		unsigned digit = vector_search_digit(page->level, offset);
		page = branch->children[digit];
		if (page == NULL)
			return NULL;
	}
	auto *leaf = (const struct vector_search_leaf *)page;
	const auto *entry = &leaf->entries[offset & VECTOR_SEARCH_RADIX_MASK];
	return entry->vector == vector ? entry : NULL;
}

/** Debit the same binding visits as live admission and materialization. */
static struct tuple *
vector_search_visible(struct vector_search_job *job,
		      const struct vector_search_entry *entry)
{
	assert(entry != NULL);
	for (uint32_t i = 0; i < entry->work; ++i) {
		job->filter_status = ann_search_control_step(job->opts.control);
		if (job->filter_status != ANN_OK)
			return NULL;
	}
	return entry->tuple;
}

/** Visibility participates in HNSW admission and stopping. */
static bool
vector_search_filter(uint64_t label, const struct ann_vector *vector, void *arg)
{
	auto *job = (struct vector_search_job *)arg;
	const auto *entry = vector_search_entry(job, label, vector);
	if (entry == NULL)
		return false;
	bool accepted = vector_search_visible(job, entry) != NULL;
	if (accepted && job->filter.fieldno != 0) {
		const char *field = entry->data;
		uint32_t fields = mp_decode_array(&field);
		uint32_t fieldno = job->filter.fieldno;
		if (fieldno > fields) {
			field = NULL;
		} else {
			for (uint32_t i = 1; i < fieldno; ++i)
				mp_next(&field);
		}
		accepted = vector_index_field_matches(&job->filter, field);
	}
	job->filtered += !accepted;
	return accepted;
}

/** Use the primary key copied on TX for distance ties. */
static int
vector_search_compare(const struct ann_candidate *left,
		      const struct ann_candidate *right, void *arg)
{
	auto *job = (struct vector_search_job *)arg;
	uint64_t a = vector_search_entry(job, left->label, left->vector)->key;
	uint64_t b = vector_search_entry(job, right->label, right->vector)->key;
	return (a > b) - (a < b);
}

static bool
vector_search_cancelled(void *arg)
{
	auto *job = (struct vector_search_job *)arg;
	return __atomic_load_n(&job->cancelled, __ATOMIC_RELAXED);
}

/** Give the worker private accounting against the shared quota. */
static int
vector_search_worker(struct coio_task *task)
{
	auto *request = container_of(task, struct vector_search_request, task);
	if (__atomic_exchange_n(&request->claimed, true, __ATOMIC_ACQ_REL))
		return 0;
	struct vector_search_job *job = request->job;
	fenv_t previous;
	if (fegetenv(&previous) != 0 || fesetenv(&job->environment) != 0) {
		job->status = ANN_INVALID;
		return 0;
	}
	struct ann_quota_memory scratch;
	ann_quota_memory_create(&scratch, job->view->memory.quota);
	struct ann_memory memory = ann_quota_memory_bind_worker(&scratch);
	job->opts.memory = &memory;
	job->status = job->view->index->ops->search(job->view->backend,
		job->query, &job->opts, job->out, &job->count);
	assert(scratch.blocks == 0);
	if (fesetenv(&previous) != 0)
		job->status = ANN_INVALID;
	return 0;
}

/** Bound queued graph pins even when readers arrive faster than the pool. */
static unsigned vector_search_inflight;

/** Detached requests that can no longer access graph or tuple data. */
static unsigned vector_search_queued;

/** Completed detached searches with snapshots to release in a TX fiber. */
static RLIST_HEAD(vector_search_gc_jobs);

/** Snapshot destruction can yield while reclaiming a retired generation. */
static struct fiber *vector_search_gc_fiber;

/** Release the index only after the last access to its quota and stats. */
static void
vector_search_job_delete(struct vector_search_job *job)
{
	if (job == NULL)
		return;
	free(job->request);
	struct memtx_vector_snapshot *view = job->view;
	vector_search_page_unref(&view->index->groups.memory, job->cache);
	struct ann_memory memory = ann_quota_memory_bind(&view->memory);
	memory.free(memory.ctx, job, job->size);
	memtx_vector_snapshot_delete(view);
}

/** Drain detached jobs before the engine shuts down. */
static int
vector_search_gc_f(va_list ap)
{
	(void)ap;
	for (;;) {
		while (!rlist_empty(&vector_search_gc_jobs)) {
			auto *job = rlist_shift_entry(&vector_search_gc_jobs,
						      struct vector_search_job,
						      in_gc);
			vector_search_job_delete(job);
			--vector_search_inflight;
		}
		if (fiber_is_cancelled() && vector_search_inflight == 0)
			break;
		fiber_yield();
	}
	vector_search_gc_fiber = NULL;
	return 0;
}

/** Summarize the work completed by HNSW. */
static void
vector_search_account(struct memtx_vector_index *index,
		      const struct ann_search_stats *stats)
{
	index->visited_candidates += stats->computed_distances;
	index->expanded_nodes += stats->expanded_nodes;
	index->search_restarts += stats->restarts;
}

/** Release the queue slot after the worker stops referencing the job. */
static int
vector_search_done(struct coio_task *task)
{
	auto *request = container_of(task, struct vector_search_request, task);
	struct vector_search_job *job = request->job;
	coio_task_destroy(task);
	free(request);
	if (job == NULL) {
		--vector_search_queued;
		return 0;
	}
	job->request = NULL;
	struct memtx_vector_index *index = job->view->index;
	vector_search_account(index, &job->stats);
	index->filtered_candidates += job->filtered;
	job->done = true;
	if (job->fiber == NULL) {
		index->search_work += job->control.work_done;
		rlist_add_tail_entry(&vector_search_gc_jobs, job, in_gc);
		fiber_wakeup(vector_search_gc_fiber);
	} else {
		--vector_search_inflight;
		fiber_wakeup(job->fiber);
		if (cord()->is_shutdown)
			fiber_wakeup(vector_search_gc_fiber);
	}
	return 0;
}

/** Capture graph and visibility together without yielding on TX. */
static struct vector_search_job *
vector_search_pin(struct vector_index_filter_ctx *filter,
		  const struct ann_search_opts *opts, const float *query)
{
	struct memtx_vector_index *index = filter->index;
	/* An index that never assigned a slot has no graph to traverse. */
	if (index->groups.count == 0)
		return NULL;
	/*
	 * A later functional index may yield before memtx has linked the
	 * new tuple's story. Keep the live reader's semantics during DML.
	 */
	if (index->search_pending_inserts != 0)
		return NULL;
	unsigned workers = cfg_geti("worker_pool_threads");
	unsigned inflight = vector_search_inflight + vector_search_queued;
	if (filter->txn != NULL || workers < 2 ||
	    inflight / 2 >= workers || cord()->is_shutdown ||
	    (memtx_tx_manager_use_mvcc_engine &&
	     space_is_system(filter->space) &&
	     !rlist_empty(&filter->space->memtx_stories)))
		return NULL;
	const struct key_def *key = filter->space->index[0]->def->key_def;
	const struct key_part *part = key->parts;
	fenv_t environment;
	if (key->part_count != 1 || key->for_func_index || part->path != NULL ||
	    part->type != FIELD_TYPE_UNSIGNED || key_part_is_nullable(part) ||
	    part->sort_order == SORT_ORDER_DESC ||
	    fegetenv(&environment) != 0)
		return NULL;
	if (index->search_cache_fieldno != part->fieldno) {
		vector_search_cache_reset(index);
		index->search_cache_fieldno = part->fieldno;
	}
	if (index->search_cache_disabled)
		return NULL;
	if (!index->search_cache_ready) {
		/* Amortize capture on read-heavy indexes. */
		if (++index->search_cache_reads < 16)
			return NULL;
		index->search_cache_reads = 0;
		if (!vector_search_cache_build(index,
					       filter->control->deadline_ns))
			return NULL;
	}
	if (vector_search_gc_fiber == NULL) {
		vector_search_gc_fiber =
			fiber_new_system("vector.sgc", vector_search_gc_f);
		if (vector_search_gc_fiber == NULL) {
			diag_clear(diag_get());
			return NULL;
		}
		fiber_set_managed_shutdown(vector_search_gc_fiber);
	}
	struct memtx_vector_snapshot *view =
		memtx_vector_snapshot_new(&index->base);
	if (view == NULL) {
		diag_clear(diag_get());
		return NULL;
	}
	size_t candidates =
		opts->candidate_limit * sizeof(struct ann_candidate);
	size_t values = filter->value_count * sizeof(*filter->values);
	size_t query_size = opts->query_dimension * sizeof(*query);
	size_t size = sizeof(struct vector_search_job) + candidates +
		      values + query_size;
	struct ann_memory memory = ann_quota_memory_bind(&view->memory);
	auto *job = (struct vector_search_job *)memory.alloc(memory.ctx, size);
	if (job == NULL) {
		memtx_vector_snapshot_delete(view);
		return NULL;
	}
	auto *request = (struct vector_search_request *)
		realloc_with_free(NULL, sizeof(struct vector_search_request));
	if (request == NULL) {
		memory.free(memory.ctx, job, size);
		memtx_vector_snapshot_delete(view);
		return NULL;
	}
	*job = {};
	*request = {};
	request->job = job;
	job->request = request;
	job->size = size;
	job->view = view;
	job->cache = index->search_cache;
	if (index->search_cache != NULL)
		++index->search_cache->refs;
	job->out = (struct ann_candidate *)(job + 1);
	char *data = (char *)job->out + candidates;
	if (values != 0)
		memcpy(data, filter->values, values);
	job->filter.fieldno = filter->fieldno;
	job->filter.value_count = filter->value_count;
	job->filter.values = (const uint64_t *)data;
	memcpy(data + values, query, query_size);
	job->query = (const float *)(data + values);
	job->environment = environment;
	job->control = *opts->control;
	job->control.ctx = job;
	job->control.should_stop = vector_search_cancelled;
	job->predicate = {vector_search_filter, job};
	job->algorithm = *(const struct ann_hnsw_search_opts *)opts->algorithm;
	job->algorithm.compare_equal = vector_search_compare;
	job->algorithm.compare_ctx = job;
	job->opts = *opts;
	job->opts.control = &job->control;
	job->opts.filter = &job->predicate;
	job->opts.algorithm = &job->algorithm;
	job->opts.stats = &job->stats;
	return job;
}

/** Cancellation takes precedence over the request deadline. */
static enum ann_status
vector_search_stop(const struct vector_search_job *job, uint64_t now)
{
	if (fiber_is_cancelled())
		return ANN_STOPPED;
	return now >= job->control.deadline_ns ? ANN_TIMEOUT : ANN_OK;
}

/** Return at the deadline even if the shared worker pool is congested. */
static enum ann_status
vector_search_dispatch(struct vector_search_job **ptr)
{
	struct vector_search_job *job = *ptr;
	++vector_search_inflight;
	++job->view->index->search_parallel;
	ERROR_INJECT_WHILE(ERRINJ_VECTOR_SEARCH_DELAY, {
		if (vector_search_stop(job, vector_index_now_ns(NULL)) !=
		    ANN_OK)
			break;
		fiber_sleep(0.001);
	});
	uint64_t now = vector_index_now_ns(NULL);
	enum ann_status stop = vector_search_stop(job, now);
	if (stop != ANN_OK) {
		--vector_search_inflight;
		if (cord()->is_shutdown)
			fiber_wakeup(vector_search_gc_fiber);
		return stop;
	}
	job->fiber = fiber();
	coio_task_create(&job->request->task, vector_search_worker,
			 vector_search_done);
	coio_task_post(&job->request->task);
	for (;;) {
		now = vector_index_now_ns(NULL);
		stop = vector_search_stop(job, now);
		if (job->done) {
			job->control.should_stop = vector_index_should_stop;
			job->control.ctx = NULL;
			if (stop != ANN_OK)
				return stop;
			return job->filter_status != ANN_OK ?
			       job->filter_status : job->status;
		}
		if (stop != ANN_OK) {
			struct vector_search_request *request = job->request;
			/*
			 * A request left behind blocking I/O can retain its EIO
			 * ticket alone. Shutdown only needs to wait for pins.
			 */
			if (!__atomic_exchange_n(&request->claimed, true,
						 __ATOMIC_ACQ_REL)) {
				request->job = NULL;
				job->request = NULL;
				++vector_search_queued;
				--vector_search_inflight;
				if (cord()->is_shutdown)
					fiber_wakeup(vector_search_gc_fiber);
				return stop;
			}
			job->fiber = NULL;
			*ptr = NULL;
			__atomic_store_n(&job->cancelled, true,
					 __ATOMIC_RELAXED);
			return stop;
		}
		fiber_yield_timeout((job->control.deadline_ns - now) / 1e9);
	}
}

int
memtx_vector_index_search(struct index *base,
			  const struct memtx_vector_search_opts *request,
			  struct port *port, double *distances)
{
	struct memtx_vector_index *index = (struct memtx_vector_index *)base;
	struct txn *txn = in_txn();
	if (txn != NULL && txn->isolation == TXN_ISOLATION_LINEARIZABLE) {
		diag_set(ClientError, ER_VECTOR_UNSUPPORTED);
		return -1;
	}
	if (request->limit > 1024 || request->offset != 0 ||
	    !std::isfinite(request->timeout) || request->timeout <= 0 ||
	    request->timeout > 30 || request->ef_search > 8192 ||
	    (request->filter == NULL) != (request->filter_fieldno == 0)) {
		diag_set(ClientError, ER_VECTOR_INVALID);
		return -1;
	}
	uint64_t started = vector_index_now_ns(NULL);
	uint64_t deadline = started +
			(uint64_t)(request->timeout * 1000000000.0);
	++index->search_requests;
	struct region *region = &fiber()->gc;
	size_t svp = region_used(region);
	const char *key = request->key;
	float *query = NULL;
	enum ann_status status = ANN_OK;
	struct ann_candidate *candidates = NULL;
	struct ann_filter filter = {};
	struct ann_search_control control = {};
	struct ann_hnsw_search_opts algorithm = {};
	struct ann_search_opts opts = {};
	struct ann_search_stats search_stats = {};
	struct vector_search_job *job = NULL;
	uint32_t count = 0;
	struct errinj *work_inj = NULL;
	uint64_t temporary_bytes = 0;
	struct vector_index_filter_ctx filter_ctx = {};
	filter_ctx.index = index;
	filter_ctx.space = space_by_id(base->def->space_id);
	filter_ctx.txn = txn;
	filter_ctx.control = &control;
	filter_ctx.fieldno = request->filter_fieldno;
	if (request->filter != NULL) {
		const char *data = request->filter;
		if (mp_typeof(*data) != MP_ARRAY) {
			diag_set(ClientError, ER_VECTOR_INVALID);
			goto fail;
		}
		filter_ctx.value_count = mp_decode_array(&data);
		if (filter_ctx.value_count > 65536) {
			diag_set(ClientError, ER_VECTOR_INVALID);
			goto fail;
		}
		uint64_t *values = filter_ctx.value_count == 0 ? NULL :
			xregion_alloc_array(region, uint64_t,
					    filter_ctx.value_count);
		for (uint32_t i = 0; i < filter_ctx.value_count; ++i) {
			if ((i & 1023) == 0 &&
			    vector_index_check_deadline(deadline) != 0)
				goto fail;
			if (data >= request->filter_end ||
			    mp_typeof(*data) != MP_UINT) {
				diag_set(ClientError, ER_VECTOR_INVALID);
				goto fail;
			}
			values[i] = mp_decode_uint(&data);
		}
		if (data != request->filter_end) {
			diag_set(ClientError, ER_VECTOR_INVALID);
			goto fail;
		}
		if (filter_ctx.value_count > 1)
			qsort(values, filter_ctx.value_count, sizeof(*values),
			      vector_u64_compare);
		filter_ctx.values = values;
	}
	/* The public entry points validate the single-part key. */
	mp_decode_array(&key);
	query = xregion_alloc_array(region, float, index->dimension);
	if (memtx_vector_decode_query(base->def, key, query) != 0)
		goto fail;
	if (vector_index_check_deadline(deadline) != 0)
		goto fail;
	if (box_check_slice() != 0)
		goto fail;
	if (request->limit == 0) {
		region_truncate(region, svp);
		index->search_duration_ns +=
			vector_index_now_ns(NULL) - started;
		return 0;
	}
	temporary_bytes = (uint64_t)filter_ctx.value_count * sizeof(uint64_t) +
		(uint64_t)index->dimension * sizeof(float) +
		(uint64_t)request->limit * sizeof(struct ann_candidate);
	if (temporary_bytes > index->temporary_peak)
		index->temporary_peak = temporary_bytes;
	memtx_tx_track_full_scan(txn, filter_ctx.space, base);
	filter.accept = vector_index_filter;
	filter.ctx = &filter_ctx;
	control = vector_index_control();
	if (control.deadline_ns == 0 || deadline < control.deadline_ns)
		control.deadline_ns = deadline;
	control.work_limit = 1ULL << 32;
	work_inj = errinj(ERRINJ_VECTOR_WORK_LIMIT, ERRINJ_INT);
	if (work_inj != NULL && work_inj->iparam > 0)
		control.work_limit = work_inj->iparam;
	algorithm.expansion = request->ef_search != 0 ?
		request->ef_search : base->def->opts.vector_ef_search;
	if (algorithm.expansion < request->limit)
		algorithm.expansion = request->limit;
	algorithm.compare_equal = memtx_vector_compare_candidates;
	algorithm.compare_ctx = filter_ctx.space->index[0]->def->key_def;
	opts.candidate_limit = request->limit;
	opts.query_dimension = index->dimension;
	opts.filter = &filter;
	opts.control = &control;
	opts.algorithm = &algorithm;
	opts.stats = &search_stats;
	job = vector_search_pin(&filter_ctx, &opts, query);
	if (job != NULL) {
		status = vector_search_dispatch(&job);
		if (job != NULL) {
			candidates = job->out;
			count = job->count;
		}
	} else {
		candidates = xregion_alloc_array(region, struct ann_candidate,
						 request->limit);
		status = index->ops->search(index->backend, query, &opts,
					    candidates, &count);
		if (filter_ctx.status != ANN_OK)
			status = filter_ctx.status;
		vector_search_account(index, &search_stats);
	}
	if (status == ANN_TIMEOUT &&
	    vector_index_check_deadline(deadline) != 0)
		goto fail;
	if (status == ANN_TIMEOUT && control.deadline_ns < deadline) {
		diag_set(FiberSliceIsExceeded);
		goto fail;
	}
	if (vector_index_diag(status, "search") != 0)
		goto fail;
	for (uint32_t i = 0; i < count; ++i) {
		if (vector_index_check_deadline(deadline) != 0)
			goto fail;
		if (box_check_slice() != 0)
			goto fail;
		struct tuple *tuple;
		if (job != NULL) {
			const auto &candidate = candidates[i];
			const auto *entry = vector_search_entry(
				job, candidate.label, candidate.vector);
			tuple = vector_search_visible(job, entry);
			filter_ctx.status = job->filter_status;
		} else {
			tuple = vector_visible_tuple(&filter_ctx,
						     candidates[i].label);
		}
		if (tuple == NULL) {
			vector_index_diag(filter_ctx.status, "visibility");
			goto fail;
		}
		port_c_add_tuple(port, tuple);
		if (distances != NULL)
			distances[i] = candidates[i].distance;
	}
	region_truncate(region, svp);
	index->search_work += job != NULL ?
			      job->control.work_done : control.work_done;
	index->search_duration_ns += vector_index_now_ns(NULL) - started;
	vector_search_job_delete(job);
	return 0;
fail:
	++index->search_errors;
	if (box_error_code(diag_last_error(diag_get())) ==
	    ER_VECTOR_TIMEOUT)
		++index->search_timeouts;
	region_truncate(region, svp);
	index->search_work += job != NULL ?
			      job->control.work_done : control.work_done;
	index->search_duration_ns += vector_index_now_ns(NULL) - started;
	vector_search_job_delete(job);
	return -1;
}

/** Maximum number of worker-pool tasks submitted by one build batch. */
enum { VECTOR_BUILD_WORKERS_MAX = 8 };

/** TX-owned state for one attempt to append a range of labels. */
struct vector_rebuild_batch {
	/** Index pinned until the rebuild returns. */
	struct memtx_vector_index *index;
	/** Validate the schema identity after waiting for workers. */
	struct index_weak_ref *ref;
	/** Allocator of the private generation. */
	struct ann_quota_memory *owner;
	/** Validate these label identities again after the wait. */
	const struct ann_build_entry *entries;
	/** Number of labels to check. */
	uint32_t count;
};

/** State passed to the common executor by CREATE INDEX and rebuild. */
struct vector_build_executor {
	/** The graph allocator may lend its reserve while the writer yields. */
	struct ann_quota_memory *owner;
	/** Inject a wait at the operation's prepublication boundary. */
	enum errinj_id publish_delay;
	/** Revalidate the caller's input on TX after all workers finish. */
	enum ann_status (*validate)(void *arg);
	/** Caller-owned validation state. */
	void *arg;
};

/** State shared by the workers for one batch. */
struct vector_build_wait {
	/** TX floating-point controls for work moved from the writer. */
	const fenv_t *environment;
	/** Fiber that drains the completions. Only accessed on TX. */
	struct fiber *fiber;
	/** Number of outstanding tasks, updated by TX completion callbacks. */
	unsigned pending;
	/** TX mirrors cancellation while the workers borrow the snapshot. */
	bool cancelled;
};

struct vector_build_tasks;

/** A queued task can outlive the caller without borrowing its inputs. */
struct vector_build_task {
	/** EIO work and completion callbacks. */
	struct coio_task task;
	/** Keeps the task storage alive until the last EIO callback. */
	struct vector_build_tasks *owner;
	/** Borrowed inputs, or NULL after detaching a queued task on TX. */
	struct vector_build_job *job;
	/** Claimed atomically by either the worker or the cancelling TX. */
	bool claimed;
};

/** Tasks for one batch, including any cancelled tasks still in EIO. */
struct vector_build_tasks {
	/** Tasks that have not completed their TX callback. */
	uint32_t pending;
	/** EIO tasks for this batch. */
	struct vector_build_task items[0];
};

/** Limit the number of task batches retained by a congested EIO queue. */
static unsigned vector_build_inflight;

/** Worker state, reused on TX only after the completion callback. */
struct vector_build_job {
	/** EIO task while the worker may still use this state. */
	struct vector_build_task *request;
	/** Parallel operation state. */
	struct vector_build_wait *wait;
	/** Shared memtx quota for this worker's private scratch owner. */
	struct quota *quota;
	/** True when the worker borrows a share of the writer's reserve. */
	bool use_reserve;
	/** Exclusive share of the reserve in that case. */
	size_t reserved;
	/** Plan the assigned half-open range. */
	ann_build_range_f plan;
	/** Adapter-owned batch pinned until every job is drained. */
	void *arg;
	/** First position to plan. */
	uint32_t begin;
	/** Position past the last assigned position. */
	uint32_t end;
	/** Worker control with its share of the batch work budget. */
	struct ann_search_control control;
	/** ANN result reported to TX. */
	enum ann_status status;
};

static bool
vector_build_worker_cancelled(void *arg)
{
	auto *wait = static_cast<struct vector_build_wait *>(arg);
	return __atomic_load_n(&wait->cancelled, __ATOMIC_RELAXED);
}

/** Keep all allocator bookkeeping private to this worker. */
static int
vector_build_job_run(struct coio_task *task)
{
	auto *request = container_of(task, struct vector_build_task, task);
	if (__atomic_exchange_n(&request->claimed, true, __ATOMIC_ACQ_REL))
		return 0;
	struct vector_build_job *job = request->job;
	const fenv_t *environment = job->wait->environment;
	fenv_t previous;
	if (environment != NULL &&
	    (fegetenv(&previous) != 0 || fesetenv(environment) != 0)) {
		job->status = ANN_INVALID;
		return 0;
	}
	struct ann_quota_memory owner;
	ann_quota_memory_create(&owner, job->quota);
	owner.use_reserve = job->use_reserve;
	owner.reserved = job->reserved;
	struct ann_memory scratch = ann_quota_memory_bind_worker(&owner);
	job->status = job->plan(job->arg, job->begin, job->end, &scratch,
				&job->control);
	assert(owner.blocks == 0 && owner.reserved == job->reserved);
	if (environment != NULL && fesetenv(&previous) != 0)
		job->status = ANN_INVALID;
	return 0;
}

/** Do not wake the writer until its last borrowed input is released. */
static int
vector_build_job_done(struct coio_task *task)
{
	auto *request = container_of(task, struct vector_build_task, task);
	struct vector_build_job *job = request->job;
	if (job != NULL) {
		job->request = NULL;
		if (--job->wait->pending == 0)
			fiber_wakeup(job->wait->fiber);
	}
	struct vector_build_tasks *owner = request->owner;
	coio_task_destroy(task);
	if (--owner->pending == 0) {
		--vector_build_inflight;
		free(owner);
	}
	return 0;
}

/** Stop queued tasks and let already running tasks release their inputs. */
static void
vector_build_stop_queued(struct vector_build_job *jobs, uint32_t count,
			 enum ann_status status)
{
	for (uint32_t i = 0; i < count; ++i) {
		struct vector_build_job *job = &jobs[i];
		struct vector_build_task *request = job->request;
		if (request == NULL ||
		    __atomic_exchange_n(&request->claimed, true,
					__ATOMIC_ACQ_REL))
			continue;
		request->job = NULL;
		job->request = NULL;
		job->status = status;
		--job->wait->pending;
	}
}

/** Wait only for workers that have already borrowed the batch inputs. */
static enum ann_status
vector_build_run_ranges(void *arg, ann_build_range_f plan, void *task,
			uint32_t count, struct ann_search_control *control,
			bool reverse)
{
	auto *exec = static_cast<struct vector_build_executor *>(arg);
	int pool_size = cfg_geti("worker_pool_threads");
	uint32_t workers = MAX(1, MIN(pool_size, VECTOR_BUILD_WORKERS_MAX));
	if (control->work_done >= control->work_limit)
		return ANN_WORK_LIMIT;
	enum ann_status status = ann_search_control_poll(control);
	if (status != ANN_OK)
		return status;
	uint64_t remaining = control->work_limit - control->work_done;
	workers = MIN(MIN(count, workers), remaining);
	assert(workers > 0);
	struct vector_build_tasks *requests = NULL;
	fenv_t environment;
	if (vector_build_inflight / 2 < (unsigned)pool_size &&
	    (!reverse || fegetenv(&environment) == 0)) {
		size_t size = sizeof(*requests) +
			      workers * sizeof(requests->items[0]);
		requests = (struct vector_build_tasks *)
			realloc_with_free(NULL, size);
		if (requests != NULL)
			memset(requests, 0, size);
	}
	if (requests == NULL) {
		struct ann_memory scratch = ann_quota_memory_bind(exec->owner);
		status = plan(task, 0, count, &scratch, control);
		return status == ANN_OK ? exec->validate(exec->arg) : status;
	}
	++vector_build_inflight;
	requests->pending = workers;
	struct vector_build_wait wait = {
		reverse ? &environment : NULL, fiber(), workers,
		fiber_is_cancelled(),
	};
	struct vector_build_job jobs[VECTOR_BUILD_WORKERS_MAX];
	bool use_reserve = exec->owner->use_reserve;
	size_t reserved = use_reserve ? exec->owner->reserved / workers /
			  QUOTA_UNIT_SIZE * QUOTA_UNIT_SIZE : 0;
	/*
	 * Lend disjoint shares without changing the recorded quota charge.
	 * DML allocates from ordinary quota until all shares are returned.
	 */
	exec->owner->use_reserve = false;
	for (uint32_t i = 0; i < workers; ++i) {
		auto *job = &jobs[i];
		struct vector_build_task *request = &requests->items[i];
		job->request = request;
		request->owner = requests;
		request->job = job;
		job->wait = &wait;
		job->quota = exec->owner->quota;
		job->use_reserve = use_reserve;
		job->reserved = reserved;
		job->plan = plan;
		job->arg = task;
		job->begin = count * i / workers;
		job->end = count * (i + 1) / workers;
		job->control = *control;
		job->control.ctx = &wait;
		job->control.should_stop = vector_build_worker_cancelled;
		job->control.work_done = 0;
		job->control.work_limit = remaining / workers +
					  (i < remaining % workers);
		coio_task_create(&request->task, vector_build_job_run,
				 vector_build_job_done);
		coio_task_post(&request->task);
	}
	while (wait.pending != 0) {
		uint64_t now = vector_index_now_ns(NULL);
		uint64_t deadline = control->deadline_ns;
		if (fiber_is_cancelled()) {
			__atomic_store_n(&wait.cancelled, true,
					 __ATOMIC_RELAXED);
			vector_build_stop_queued(jobs, workers, ANN_STOPPED);
		} else if (deadline != 0 && now >= deadline) {
			vector_build_stop_queued(jobs, workers, ANN_TIMEOUT);
		} else if (deadline != 0) {
			fiber_yield_timeout((deadline - now) / 1000000000.0);
			continue;
		}
		if (wait.pending != 0)
			fiber_yield();
	}
	ERROR_INJECT_COUNTDOWN(ERRINJ_VECTOR_PUBLISH_COUNTDOWN, {
		errinj(exec->publish_delay, ERRINJ_BOOL)->bparam = true;
	});
	ERROR_INJECT_YIELD(exec->publish_delay);
	exec->owner->use_reserve = use_reserve;
	for (uint32_t i = 0; i < workers; ++i)
		control->work_done += jobs[i].control.work_done;

	/* Workers retained the old deadline while TX entered a new slice. */
	control->deadline_ns = vector_index_slice_deadline();
	status = ann_search_control_poll(control);
	if (status != ANN_OK)
		return status;
	status = exec->validate(exec->arg);
	if (status != ANN_OK)
		return status;
	/*
	 * A lane can exhaust its share while others have room. Retry that
	 * range on TX using what remains of the common work and quota limits.
	 * The first attempt's work stays charged.
	 */
	struct ann_memory scratch = ann_quota_memory_bind(exec->owner);
	for (uint32_t i = 0; i < workers; ++i) {
		const struct vector_build_job *job = &jobs[i];
		status = job->status;
		if (status == ANN_WORK_LIMIT || status == ANN_OUT_OF_MEMORY)
			status = plan(task, job->begin, job->end, &scratch,
				      control);
		if (status != ANN_OK)
			return status;
	}
	return ANN_OK;
}

static enum ann_status
vector_build_run(void *arg, ann_build_range_f plan, void *task,
		 uint32_t count, struct ann_search_control *control)
{
	return vector_build_run_ranges(arg, plan, task, count, control, false);
}

static enum ann_status
vector_build_reverse_run(void *arg, ann_build_range_f plan, void *task,
			 uint32_t count, struct ann_search_control *control)
{
	return vector_build_run_ranges(arg, plan, task, count, control, true);
}

/** Discard planning if the index or any retained group has been replaced. */
static enum ann_status
vector_rebuild_validate(void *arg)
{
	auto *batch = static_cast<struct vector_rebuild_batch *>(arg);
	if (!index_weak_ref_check(batch->ref))
		return ANN_BUSY;
	for (uint32_t i = 0; i < batch->count; ++i) {
		const struct ann_build_entry *entry = &batch->entries[i];
		struct vector_group *group =
			vector_group_get(batch->index, entry->label);
		if (group == NULL || group->vector != entry->vector)
			return ANN_BUSY;
	}
	return ANN_OK;
}

/** Finish a stale range on TX to guarantee progress under DML. */
static enum ann_status
vector_rebuild_insert(struct memtx_vector_index *index, uint64_t label,
		      struct ann_search_control *control)
{
	struct vector_group *group = vector_group_get(index, label);
	if (group == NULL || index->ops->contains(index->builder, label))
		return ANN_OK;
	struct ann_change *change = NULL;
	enum ann_status status = index->ops->prepare_shared(
		index->builder, label, group->vector, &change);
	if (status == ANN_OK) {
		status = index->ops->apply(change, control);
		if (status != ANN_OK)
			index->ops->rollback(change);
		index->ops->finish(change);
	}
	if (status == ANN_OK)
		index->ops->set_live(index->builder, label,
				     group->live_count != 0);
	return status;
}

/** Plan and publish a bounded range of retained embedding groups. */
static enum ann_status
vector_rebuild_append(struct vector_rebuild_batch *batch, uint32_t begin,
		      uint32_t end, struct ann_search_control *control)
{
	struct memtx_vector_index *index = batch->index;
	struct ann_build_entry entries[ANN_BUILD_BATCH_MAX];
	uint32_t count = 0;
	for (uint32_t i = begin; i < end; ++i) {
		struct vector_group *group =
			vector_group_get(index, (uint64_t)i + 1);
		if (group == NULL ||
		    index->ops->contains(index->builder, group->label))
			continue;
		entries[count++] = {group->label, group->vector};
	}
	if (count == 0)
		return ANN_OK;
	if (count > 1 && index->ops->build_append != NULL) {
		batch->entries = entries;
		batch->count = count;
		struct vector_build_executor worker = {
			batch->owner, ERRINJ_VECTOR_REBUILD_PUBLISH_DELAY,
			vector_rebuild_validate, batch,
		};
		struct ann_build_executor exec = {
			&worker, vector_build_run, vector_build_reverse_run,
		};
		enum ann_status status = index->ops->build_append(
			index->builder, entries, count, &exec, control);
		if (status == ANN_OK) {
			for (uint32_t i = 0; i < count; ++i) {
				uint64_t label = entries[i].label;
				struct vector_group *group =
					vector_group_get(index, label);
				index->ops->set_live(index->builder, label,
						     group->live_count != 0);
			}
			return ANN_OK;
		}
		if (status != ANN_BUSY || !index_weak_ref_check(batch->ref))
			return status;
	}
	for (uint32_t i = begin; i < end; ++i) {
		enum ann_status status =
			vector_rebuild_insert(index, (uint64_t)i + 1, control);
		if (status != ANN_OK)
			return status;
	}
	return ANN_OK;
}

int
memtx_vector_index_rebuild(struct index *base)
{
	struct memtx_vector_index *index = (struct memtx_vector_index *)base;
	if (index->transient_memory != NULL) {
		diag_set(ClientError, ER_MODIFY_INDEX, base->def->name,
			 base->def->space_name,
			 "VECTOR rebuild is in progress");
		return -1;
	}
	if (!vector_reserve_maintenance(index)) {
		diag_set(OutOfMemory, 0, "vector index", "rebuild reserve");
		return -1;
	}
	struct ann_quota_memory *owner =
		vector_generation_new(index, index->memory_owner->quota);
	owner->reserved = index->maintenance.reserved;
	index->maintenance.reserved = 0;
	owner->use_reserve = true;
	struct ann_memory memory = ann_quota_memory_bind(owner);
	struct ann_hnsw_config algorithm = {
		base->def->opts.vector_m,
		base->def->opts.vector_ef_construction,
		base->def->opts.vector_ef_search,
	};
	struct ann_config config = {index->dimension, index->metric,
				    &algorithm};
	struct ann_backend *replacement = NULL;
	struct ann_search_control control = vector_index_control();
	struct index_weak_ref ref;
	index_weak_ref_create(&ref, base);
	uint32_t end = index->groups.count;
	int64_t yield_deadline = clock_monotonic64() + 1000000;
	int rc = -1;
	index_ref(base);
	index->transient_memory = owner;
	index->builder_inserts = 0;
	index->builder_insert_limit = MAX(64, index->groups.live_count / 4);
	enum ann_status status = index->ops->create(&config, &memory,
						      &replacement);
	if (status != ANN_OK)
		goto fail_status;
	index->builder = replacement;
	owner->use_reserve = false;
	for (uint32_t i = 0; i < end;) {
		if (box_check_slice() != 0)
			goto out;
		bool must_yield = clock_monotonic64() >= yield_deadline;
		ERROR_INJECT(ERRINJ_VECTOR_REBUILD_DELAY, {
			must_yield = true;
		});
		if (must_yield) {
			ERROR_INJECT_YIELD(ERRINJ_VECTOR_REBUILD_DELAY);
			fiber_sleep(0);
			if (fiber_is_cancelled()) {
				diag_set(FiberIsCancelled);
				goto out;
			}
			if (!index_weak_ref_check(&ref)) {
				diag_set(ClientError, ER_MODIFY_INDEX,
					 base->def->name, base->def->space_name,
					 "VECTOR replaced during rebuild");
				goto out;
			}
			control = vector_index_control();
			yield_deadline = clock_monotonic64() + 1000000;
		}
		uint32_t next = i + MIN(end - i, (uint32_t)ANN_BUILD_BATCH_MAX);
		struct vector_rebuild_batch batch = {
			index, &ref, owner, NULL, 0,
		};
		owner->use_reserve = true;
		status = vector_rebuild_append(&batch, i, next, &control);
		owner->use_reserve = false;
		if (!index_weak_ref_check(&ref)) {
			diag_set(ClientError, ER_MODIFY_INDEX,
				 base->def->name, base->def->space_name,
				 "VECTOR replaced during rebuild");
			goto out;
		}
		if (status != ANN_OK)
			goto fail_status;
		i = next;
		if (owner->bytes > index->temporary_peak)
			index->temporary_peak = owner->bytes;
	}
	{
		struct ann_backend *old_backend = index->backend;
		struct ann_quota_memory *old_owner = index->memory_owner;
		index->backend = replacement;
		index->memory_owner = owner;
		index->generation = ++vector_generation_next;
		index->transient_memory = old_owner;
		replacement = old_backend;
		ann_quota_memory_reserve(owner, 0);
		owner->use_reserve = false;
		owner = old_owner;
	}
	rc = 0;
	goto out;
fail_status:
	vector_index_diag(status, "rebuild");
out:
	index->builder = NULL;
	owner->use_reserve = false;
	ann_quota_memory_reserve(owner, 0);
	ann_quota_memory_start_gc(owner);
	ERROR_INJECT_YIELD(ERRINJ_VECTOR_REBUILD_GC_DELAY);
	index->ops->destroy(replacement);
	index->transient_memory = NULL;
	vector_generation_unref(owner);
	if (rc == 0) {
		++index->rebuilds;
		if (index_weak_ref_check(&ref))
			vector_schedule_rebuild(index);
	} else {
		++index->rebuild_errors;
	}
	/* DROP can leave this fiber as the last owner of the index. */
	if (base->refs == 1) {
		ann_quota_memory_start_gc(index->memory_owner);
		ann_quota_memory_start_gc(&index->common_memory);
		ann_quota_memory_start_gc(&index->vector_memory);
	}
	index_unref(base);
	return rc;
}

static int
vector_auto_rebuild_f(va_list ap)
{
	(void)ap;
	struct memtx_vector_index *index = (struct memtx_vector_index *)
		fiber_get_ctx(fiber());
	struct index_weak_ref ref;
	index_weak_ref_create(&ref, &index->base);
	int rc = -1;
	if (index_weak_ref_check(&ref) && index->transient_memory == NULL)
		rc = memtx_vector_index_rebuild(&index->base);
	index->gc_fiber = NULL;
	if (rc == 0 && index_weak_ref_check(&ref))
		vector_schedule_rebuild(index);
	index_unref(&index->base);
	return 0;
}

/** Navigation references may outlive the tuple binding released by MVCC. */
static void
vector_release_tuple(void *tuple)
{
	tuple_unref((struct tuple *)tuple);
}

/** Share only within one primary-key history, never between distinct rows. */
static enum ann_status
vector_prepare_group(struct memtx_vector_index *index, struct tuple *tuple,
		     struct tuple *source, struct vector_group **out)
{
	struct index_def *def = index->base.def;
	struct vector_binding *previous = vector_binding_find(index, source);
	struct space *space = space_by_id(def->space_id);
	bool same_row = previous != NULL &&
		tuple_compare(source, HINT_NONE, tuple, HINT_NONE,
			      space->index[0]->def->key_def) == 0;
	if (same_row) {
		const char *a = tuple_field_by_part(source, def->key_def->parts,
						    MULTIKEY_NONE);
		const char *b = tuple_field_by_part(tuple, def->key_def->parts,
						    MULTIKEY_NONE);
		const char *a_end = a;
		const char *b_end = b;
		mp_next(&a_end);
		mp_next(&b_end);
		if (a_end - a == b_end - b && memcmp(a, b, a_end - a) == 0) {
			*out = previous->group;
			return ANN_OK;
		}
	}
	const char *field = tuple_field_by_part(
		tuple, def->key_def->parts, MULTIKEY_NONE);
	uint32_t dimension;
	const char *packed = mp_decode_embedding(&field, &dimension);
	if (packed == NULL || dimension != index->dimension)
		return ANN_INVALID;
	enum ann_status status = ann_vector_validate_le(
		packed, index->dimension, index->metric);
	if (status != ANN_OK)
		return status;
	if (same_row &&
	    memcmp(packed, ann_vector_data(previous->group->vector),
		   index->dimension * sizeof(float)) == 0) {
		*out = previous->group;
		return ANN_OK;
	}
	if (!vector_reserve_maintenance(index))
		return ANN_OUT_OF_MEMORY;
	status = ann_tuple_map_prepare(&index->groups);
	if (status != ANN_OK)
		return status;
	struct ann_memory memory = index->groups.memory;
	struct vector_group *group = (struct vector_group *)
		memory.alloc(memory.ctx, sizeof(*group));
	if (group == NULL)
		return ANN_OUT_OF_MEMORY;
	rlist_create(&group->versions);
	group->live_count = 0;
	struct ann_memory vector_memory =
		ann_quota_memory_bind(&index->vector_memory);
	group->vector = ann_vector_borrow(
		&vector_memory, packed, index->dimension, tuple,
		vector_release_tuple);
	if (group->vector != NULL)
		tuple_ref(tuple);
	if (group->vector == NULL) {
		memory.free(memory.ctx, group, sizeof(*group));
		return ANN_OUT_OF_MEMORY;
	}
	group->label = ann_tuple_map_insert(&index->groups, group);
	*out = group;
	return ANN_OK;
}

/** Attach a version after the graph and label have been published. */
static void
vector_binding_publish(struct memtx_vector_index *index,
		       struct vector_binding *binding,
		       struct vector_group *group, struct tuple *tuple,
		       bool confirmed)
{
	binding->confirmed = confirmed;
	binding->tuple = tuple;
	binding->group = group;
	binding->live = true;
	rlist_add_entry(&group->versions, binding, link);
	++group->live_count;
	uint64_t label = ann_tuple_map_insert(&index->tuples, tuple);
	index->tuples.values[label - 1] = (uintptr_t)binding;
	tuple_ref(tuple);
	vector_group_set_live(index, group);
	vector_search_update(index, group, false);
}

/** Both scalar failure and a rejected DDL batch discard unpublished groups. */
static void
vector_group_delete(struct memtx_vector_index *index, struct vector_group *group)
{
	assert(rlist_empty(&group->versions));
	ann_tuple_map_remove(&index->groups, group);
	ann_vector_unref(group->vector);
	struct ann_memory memory = index->groups.memory;
	memory.free(memory.ctx, group, sizeof(*group));
}

/** TX validation after the worker wait, before the graph can publish. */
struct vector_create_batch {
	/** Unpublished DDL index. */
	struct memtx_vector_index *index;
	/** Reserve one tuple binding for each staged group. */
	uint32_t count;
	/** Re-read the primary range in the DDL transaction. */
	int (*validate)(void *arg);
	/** The caller's pinned tuples and primary cursor. */
	void *arg;
	/** Preserve a diagnostic raised by the range check. */
	int validation_result;
};

/** The DML trigger can consume tuple-map capacity while the DDL yields. */
static enum ann_status
vector_create_validate(void *arg)
{
	auto *batch = static_cast<struct vector_create_batch *>(arg);
	batch->validation_result = batch->validate(batch->arg);
	if (batch->validation_result < 0)
		return ANN_INVALID;
	if (batch->validation_result > 0)
		return ANN_BUSY;
	return ann_tuple_map_reserve(&batch->index->tuples, batch->count);
}

int
memtx_vector_index_build_batch(struct index *base, struct tuple **tuples,
			       uint32_t count, int (*validate)(void *),
			       void *validate_arg)
{
	static_assert((int)MEMTX_VECTOR_BUILD_BATCH_MAX <= ANN_BUILD_BATCH_MAX);
	assert(count > 1 && count <= MEMTX_VECTOR_BUILD_BATCH_MAX);
	auto *index = (struct memtx_vector_index *)base;
	if (index->ops->build_append == NULL)
		return 1;
	struct ann_memory memory = index->tuples.memory;
	struct vector_binding *bindings[MEMTX_VECTOR_BUILD_BATCH_MAX];
	struct vector_group *groups[MEMTX_VECTOR_BUILD_BATCH_MAX];
	struct ann_build_entry entries[MEMTX_VECTOR_BUILD_BATCH_MAX];
	struct vector_create_batch batch = {
		index, count, validate, validate_arg, 0,
	};
	struct vector_build_executor worker = {
		index->memory_owner, ERRINJ_VECTOR_BUILD_PUBLISH_DELAY,
		vector_create_validate, &batch,
	};
	struct ann_build_executor exec = {
		&worker, vector_build_run, vector_build_reverse_run,
	};
	struct ann_search_control control = vector_index_control();
	enum ann_status status = ANN_OK;
	uint32_t staged = 0;
	for (; staged < count; ++staged) {
		status = vector_prepare_group(index, tuples[staged], NULL,
					      &groups[staged]);
		if (status != ANN_OK)
			break;
		bindings[staged] = (struct vector_binding *)
			memory.alloc(memory.ctx, sizeof(*bindings[staged]));
		if (bindings[staged] == NULL) {
			vector_group_delete(index, groups[staged]);
			status = ANN_OUT_OF_MEMORY;
			break;
		}
		struct vector_group *group = groups[staged];
		entries[staged] = {group->label, group->vector};
	}
	if (status == ANN_OK)
		status = index->ops->build_append(index->backend, entries,
						  count, &exec, &control);
	if (status != ANN_OK) {
		for (uint32_t i = 0; i < staged; ++i) {
			memory.free(memory.ctx, bindings[i],
				    sizeof(*bindings[i]));
			vector_group_delete(index, groups[i]);
		}
		if (batch.validation_result < 0)
			return -1;
		if (status == ANN_BUSY)
			return 1;
		return vector_index_diag(status, "build");
	}
	for (uint32_t i = 0; i < count; ++i)
		vector_binding_publish(index, bindings[i], groups[i],
				       tuples[i], true);
	index->embedding_peak = MAX(index->embedding_peak,
				    (uint64_t)index->groups.live_count);
	return 0;
}

void
memtx_vector_index_set_replace_source(struct index *base, struct tuple *tuple,
				      bool unconfirmed)
{
	auto *index = (struct memtx_vector_index *)base;
	index->replace_source = tuple;
	index->replace_unconfirmed = unconfirmed;
}

/** Result extending a regular memtx result with rollback state. */
struct vector_replace_result {
	/** Positional result returned to the transaction manager. */
	struct memtx_index_replace_result base;
	/** Unresolved graph changes in the published and rebuilding graphs. */
	struct ann_change *changes[2];
	/** Binding for the tuple removed in this statement, if any. */
	struct vector_binding *old;
	/** Binding reactivated by a physical history rebind, if any. */
	struct vector_binding *existing;
	/** New binding whose publication is covered by this statement. */
	struct vector_binding *added;
	/** Visibility of the removed tuple before this statement. */
	bool old_live;
	/** Visibility of the reactivated tuple before this statement. */
	bool existing_live;
	/** Whether the added binding also created its embedding group. */
	bool new_group;
	/** The new binding counts as an incomplete physical MVCC insert. */
	bool pending_insert;
};

/** Release a tuple binding and optionally reclaim its slot. */
static void
vector_binding_remove(struct memtx_vector_index *index,
		      struct vector_binding *binding, bool reclaim_graph);

/** Stage a tuple change in both active graph generations. */
static int
vector_replace(struct memtx_vector_index *index, struct tuple *old_tuple,
	       struct tuple *new_tuple, struct vector_replace_result *result)
{
	struct tuple *source = index->replace_source;
	index->replace_source = NULL;
	bool confirmed = !index->replace_unconfirmed;
	index->replace_unconfirmed = false;
	if (source == NULL)
		source = old_tuple;
	result->base.replaced = {old_tuple, HINT_NONE};
	result->base.successor = memtx_index_entry_null;
	result->base.inserted = {new_tuple, HINT_NONE};
	if (old_tuple == new_tuple)
		return 0;
	struct vector_binding *old = vector_binding_find(index, old_tuple);
	struct vector_binding *existing = vector_binding_find(index, new_tuple);
	if (old_tuple != NULL && old == NULL)
		return vector_index_diag(ANN_NOT_FOUND, "old tuple");

	struct ann_memory memory = ann_quota_memory_bind(&index->common_memory);
	struct vector_binding *binding = NULL;
	struct vector_group *group = NULL;
	struct ann_backend *backends[] = {index->backend, index->builder};
	struct ann_search_control control = vector_index_control();
	enum ann_status status = ANN_OK;
	if (new_tuple != NULL && existing == NULL) {
		status = ann_tuple_map_prepare(&index->tuples);
		if (status != ANN_OK)
			goto fail;
		binding = (struct vector_binding *)
			memory.alloc(memory.ctx, sizeof(*binding));
		if (binding == NULL) {
			status = ANN_OUT_OF_MEMORY;
			goto fail;
		}
		status = vector_prepare_group(index, new_tuple, source, &group);
		if (status != ANN_OK)
			goto fail;
		result->new_group =
			!index->ops->contains(index->backend, group->label);
		if (result->new_group) {
			for (int i = 0; i < 2 && backends[i] != NULL; ++i) {
				status = index->ops->prepare_shared(
					backends[i], group->label,
					group->vector, &result->changes[i]);
				if (status == ANN_OK)
					status = index->ops->apply(
						result->changes[i], &control);
				if (status != ANN_OK)
					goto fail;
			}
		}
	}

	/* Bindings publish only after every graph has accepted the write. */
	result->old = old;
	result->existing = existing;
	result->added = binding;
	result->old_live = old != NULL && old->live;
	result->existing_live = existing != NULL && existing->live;
	if (old != NULL &&
	    (!memtx_tx_manager_use_mvcc_engine || binding == NULL))
		vector_binding_set_live(index, old, false);
	if (existing != NULL)
		vector_binding_set_live(index, existing, true);
	if (binding != NULL) {
		result->pending_insert = !confirmed;
		index->search_pending_inserts += result->pending_insert;
		vector_binding_publish(index, binding, group, new_tuple,
				       confirmed);
	}
	return 0;

fail:
	for (int i = 1; i >= 0; --i) {
		index->ops->rollback(result->changes[i]);
		index->ops->finish(result->changes[i]);
	}
	if (result->new_group)
		vector_group_delete(index, group);
	if (binding != NULL)
		memory.free(memory.ctx, binding, sizeof(*binding));
	return vector_index_diag(status, "replace");
}

/** Resolve graph savepoints at the end of the non-yielding memtx statement. */
static void
vector_replace_finish(struct memtx_vector_index *index,
		      struct vector_replace_result *result, bool rollback)
{
	for (int i = 1; i >= 0; --i) {
		if (rollback)
			index->ops->rollback(result->changes[i]);
		index->ops->finish(result->changes[i]);
	}
	if (rollback) {
		if (result->added != NULL)
			vector_binding_remove(index, result->added, false);
		if (result->old != NULL)
			vector_binding_set_live(index, result->old,
						result->old_live);
		if (result->existing != NULL)
			vector_binding_set_live(index, result->existing,
						result->existing_live);
	} else if (result->added != NULL) {
		index->embedding_peak = MAX(index->embedding_peak,
					    (uint64_t)index->groups.live_count);
		if (result->new_group && index->builder != NULL)
			++index->builder_inserts;
	}
	index->search_pending_inserts -= result->pending_insert;
}

int
memtx_vector_index_replace(struct index *base, struct tuple *old_tuple,
			   struct tuple *new_tuple, struct rlist *results)
{
	auto *index = (struct memtx_vector_index *)base;
	auto *result = xregion_alloc_object(&fiber()->gc,
					    struct vector_replace_result);
	*result = {};
	if (vector_replace(index, old_tuple, new_tuple, result) != 0)
		return -1;
	rlist_add_tail(results, &result->base.link);
	return 0;
}

void
memtx_vector_index_replace_finish(struct index *base, struct rlist *results,
				  bool rollback)
{
	auto *record = rlist_first_entry(results,
					 struct memtx_index_replace_result,
					 link);
	auto *result = container_of(record, struct vector_replace_result, base);
	vector_replace_finish((struct memtx_vector_index *)base, result,
			      rollback);
}

/** Add a binding while populating an index. */
static int
memtx_vector_index_replace_entry(struct index *base, struct tuple *old_tuple,
				 struct memtx_index_entry new_entry,
				 enum dup_replace_mode mode,
				 struct memtx_index_entry *replaced,
				 struct memtx_index_entry *successor)
{
	(void)old_tuple;
	(void)mode;
	auto *index = (struct memtx_vector_index *)base;
	struct vector_replace_result result = {};
	if (vector_replace(index, NULL, new_entry.tuple, &result) != 0)
		return -1;
	vector_replace_finish(index, &result, false);
	*replaced = result.base.replaced;
	*successor = result.base.successor;
	return 0;
}

/** Retire a binding without removing its routing node. */
static int
memtx_vector_index_delete_entry(struct index *base,
				struct memtx_index_entry entry,
				struct memtx_index_entry *removed)
{
	auto *index = (struct memtx_vector_index *)base;
	struct vector_replace_result result = {};
	if (vector_replace(index, entry.tuple, NULL, &result) != 0)
		return -1;
	vector_replace_finish(index, &result, false);
	*removed = result.base.replaced;
	return 0;
}

struct memtx_vector_snapshot *
memtx_vector_snapshot_new(struct index *base)
{
	auto *index = (struct memtx_vector_index *)base;
	auto *view = (struct memtx_vector_snapshot *)
		realloc_with_free(NULL, sizeof(struct memtx_vector_snapshot));
	if (view == NULL) {
		vector_index_diag(ANN_OUT_OF_MEMORY, "read view");
		return NULL;
	}
	*view = {};
	view->index = index;
	view->source_memory = index->memory_owner;
	ann_quota_memory_create(&view->memory, index->memory_owner->quota);
	struct ann_memory memory = ann_quota_memory_bind(&view->memory);
	enum ann_status status = index->ops->snapshot(index->backend, &memory,
						     &view->backend);
	if (vector_index_diag(status, "read view") != 0) {
		assert(view->memory.blocks == 0);
		free(view);
		return NULL;
	}
	index_ref(base);
	auto *owner = (struct vector_generation_memory *)view->source_memory;
	assert(owner->refs < UINT32_MAX);
	++owner->refs;
	rlist_add_tail_entry(&index->read_views, view, link);
	return view;
}

void
memtx_vector_snapshot_delete(struct memtx_vector_snapshot *view)
{
	struct memtx_vector_index *index = view->index;
	index->ops->destroy(view->backend);
	assert(view->memory.blocks == 0);
	rlist_del_entry(view, link);
	vector_generation_unref(view->source_memory);
	free(view);
	index_unref(&index->base);
}

int
memtx_vector_snapshot_search(struct memtx_vector_snapshot *view,
			     const float *query,
			     const struct ann_search_opts *opts,
			     struct ann_candidate *out, uint32_t *count)
{
	struct ann_quota_memory scratch;
	ann_quota_memory_create(&scratch, view->memory.quota);
	struct ann_memory memory = ann_quota_memory_bind(&scratch);
	struct ann_search_opts request = *opts;
	request.memory = &memory;
	struct ann_search_control slice = vector_index_control();
	uint64_t deadline = opts->control->deadline_ns;
	if (slice.deadline_ns != 0 && slice.deadline_ns < deadline)
		opts->control->deadline_ns = slice.deadline_ns;
	opts->control->should_stop = vector_index_should_stop;
	struct errinj *inj = errinj(ERRINJ_VECTOR_WORK_LIMIT, ERRINJ_INT);
	if (inj != NULL && inj->iparam > 0)
		opts->control->work_limit = inj->iparam;
	enum ann_status status = view->index->ops->search(view->backend,
		query, &request, out, count);
	assert(scratch.blocks == 0);
	if (status == ANN_TIMEOUT && opts->control->deadline_ns < deadline) {
		diag_set(FiberSliceIsExceeded);
		return -1;
	}
	return vector_index_diag(status, "read view search");
}

static ssize_t
memtx_vector_index_size(struct index *base)
{
	struct space *space = space_by_id(base->def->space_id);
	return index_size(space->index[0]);
}

/** Return the index quota charge across retained generations. */
static ssize_t
memtx_vector_index_bsize(struct index *base)
{
	struct memtx_vector_index *index = (struct memtx_vector_index *)base;
	return vector_snapshot_bytes(index) + index->common_memory.bytes +
		index->vector_memory.bytes + index->memory_owner->bytes +
		(index->transient_memory == NULL ? 0 :
		 index->transient_memory->bytes);
}

/** Report current index-owned bytes and cumulative search counters. */
static void
memtx_vector_index_stat(struct index *base, struct info_handler *handler)
{
	struct memtx_vector_index *index = (struct memtx_vector_index *)base;
	struct ann_backend_stats stats;
	index->ops->stat(index->backend, &stats);
	struct space *space = space_by_id(base->def->space_id);
	ssize_t current = index_size(space->index[0]);
	uint64_t live = current > 0 ? (uint64_t)current : 0;
	uint64_t retained = index->tuples.live_count > live ?
		index->tuples.live_count - live : 0;
	uint64_t vector_bytes = index->vector_memory.payload_bytes -
		index->vector_memory.blocks * ann_vector_overhead();
	uint64_t active_vectors = 0;
	uint64_t borrowed_vectors = 0;
	for (uint32_t i = 0; i < index->groups.count; ++i) {
		struct vector_group *group = vector_group_get(index, i + 1);
		if (group == NULL)
			continue;
		uint64_t size = index->dimension * sizeof(float);
		if (ann_vector_is_borrowed(group->vector))
			borrowed_vectors += size;
		else
			active_vectors += size;
	}
	uint64_t retained_vectors = vector_bytes - active_vectors;
	uint64_t lookup_bytes = stats.lookup_bytes +
		index->common_memory.bytes +
		index->vector_memory.bytes - vector_bytes;
	uint64_t graph_bytes = stats.graph_bytes +
		index->memory_owner->bytes - stats.resident_bytes;
	uint64_t current_bytes = index->memory_owner->bytes +
		index->common_memory.bytes + index->vector_memory.bytes;
	uint64_t transient = index->transient_memory == NULL ? 0 :
		index->transient_memory->bytes;
	uint64_t read_views = vector_snapshot_bytes(index);
	uint64_t reserved = index->maintenance.reserved +
		(index->transient_memory == NULL ? 0 :
		 index->transient_memory->reserved);
	const char *distance = "l2";
	switch (base->def->opts.vector_distance) {
	case VECTOR_INDEX_DISTANCE_L2:
		break;
	case VECTOR_INDEX_DISTANCE_COSINE:
		distance = "cosine";
		break;
	case VECTOR_INDEX_DISTANCE_IP:
		distance = "ip";
		break;
	default:
		unreachable();
	}
	info_begin(handler);
	info_table_begin(handler, "config");
	info_append_int(handler, "dimension", index->dimension);
	info_append_str(handler, "distance", distance);
	info_append_str(handler, "algorithm", "hnsw");
	info_append_str(handler, "scalar", "float32");
	info_append_str(handler, "numeric_contract", "f32_f64_v1");
	info_append_int(handler, "ef_search", base->def->opts.vector_ef_search);
	info_table_end(handler);
	info_table_begin(handler, "limits");
	info_append_int(handler, "dimension", MEMTX_VECTOR_MAX_DIMENSION);
	info_append_int(handler, "limit", 1024);
	info_append_int(handler, "ef_search", 8192);
	info_append_int(handler, "filter_values", 65536);
	info_append_double(handler, "timeout", 30);
	info_append_double(handler, "default_timeout", 1);
	info_append_int(handler, "work", 1ULL << 32);
	info_table_end(handler);
	info_table_begin(handler, "versions");
	info_append_int(handler, "live", live);
	info_append_int(handler, "retained", retained);
	info_append_int(handler, "retired", stats.retired);
	info_table_end(handler);
	info_table_begin(handler, "slots");
	info_append_int(handler, "capacity", stats.capacity);
	info_append_int(handler, "reusable", stats.reclaimable);
	info_append_int(handler, "embeddings", index->groups.live_count);
	info_append_int(handler, "embedding_peak", index->embedding_peak);
	uint64_t nodes;
	index->ops->reclaimable(index->backend, &nodes);
	info_append_int(handler, "nodes", nodes);
	info_append_int(handler, "node_limit", 2 * index->embedding_peak + 64);
	info_table_end(handler);
	info_table_begin(handler, "memory");
	info_append_int(handler, "graph", graph_bytes);
	info_append_int(handler, "vectors",
			active_vectors);
	info_append_int(handler, "borrowed_vectors", borrowed_vectors);
	info_append_int(handler, "lookup", lookup_bytes);
	info_append_int(handler, "retained", retained_vectors);
	info_append_int(handler, "temporary_peak", index->temporary_peak);
	info_append_int(handler, "maintenance_reserved", reserved);
	info_append_int(handler, "transient", transient);
	info_append_int(handler, "read_views", read_views);
	info_append_int(handler, "total",
			current_bytes + transient + read_views);
	info_table_begin(handler, "generations");
	info_append_int(handler, "current", current_bytes);
	info_append_int(handler, "transient", transient);
	info_append_int(handler, "read_views", read_views);
	info_table_end(handler);
	info_table_end(handler);
	info_table_begin(handler, "search");
	info_append_int(handler, "requests", index->search_requests);
	info_append_int(handler, "parallel", index->search_parallel);
	info_append_int(handler, "visibility_builds",
			index->search_cache_builds);
	info_append_int(handler, "errors", index->search_errors);
	info_append_int(handler, "timeouts", index->search_timeouts);
	info_append_int(handler, "duration_ns", index->search_duration_ns);
	info_append_int(handler, "visited_candidates",
			index->visited_candidates);
	info_append_int(handler, "work", index->search_work);
	info_append_int(handler, "filtered_candidates",
			index->filtered_candidates);
	info_table_end(handler);
	info_table_begin(handler, "maintenance");
	info_append_int(handler, "rebuilds", index->rebuilds);
	info_append_int(handler, "errors", index->rebuild_errors);
	info_append_bool(handler, "running", index->transient_memory != NULL);
	info_append_int(handler, "admitted", index->builder_inserts);
	info_append_int(handler, "admission_limit",
			index->builder_insert_limit);
	info_table_end(handler);
	info_table_begin(handler, "hnsw");
	info_append_int(handler, "layers", stats.graph_layers);
	info_append_int(handler, "expanded_nodes", index->expanded_nodes);
	info_append_int(handler, "restarts", index->search_restarts);
	info_append_int(handler, "generation", index->generation);
	info_append_int(handler, "m", base->def->opts.vector_m);
	info_append_int(handler, "ef_construction",
			base->def->opts.vector_ef_construction);
	info_table_end(handler);
	info_end(handler);
}

static struct index_read_view *
memtx_vector_index_create_read_view(struct index *base)
{
	return memtx_vector_read_view_new(base);
}

/**
 * Release a binding after GC or statement undo. Undo already restored the
 * graph and must not attempt to reclaim a slot in the restored root.
 */
static void
vector_binding_remove(struct memtx_vector_index *index,
		      struct vector_binding *binding, bool reclaim_graph)
{
	struct vector_group *group = binding->group;
	struct tuple *tuple = binding->tuple;
	rlist_del_entry(binding, link);
	bool last = rlist_empty(&group->versions);
	if (!last || reclaim_graph)
		vector_binding_change_live(index, binding, false);
	vector_search_update(index, group, last);
	ann_tuple_map_remove(&index->tuples, tuple);
	struct ann_memory memory = ann_quota_memory_bind(&index->common_memory);
	memory.free(memory.ctx, binding, sizeof(*binding));
	tuple_unref(tuple);
	if (!last)
		return;
	if (reclaim_graph) {
		index->ops->reclaim(index->backend, group->label);
		if (index->builder != NULL &&
		    index->ops->contains(index->builder, group->label))
			index->ops->reclaim(index->builder, group->label);
	}
	ann_tuple_map_remove(&index->groups, group);
	ann_vector_unref(group->vector);
	memory.free(memory.ctx, group, sizeof(*group));
	if (reclaim_graph)
		vector_schedule_rebuild(index);
}

void
memtx_vector_index_set_confirmed(struct index *base, struct tuple *tuple,
				 bool confirmed)
{
	auto *index = (struct memtx_vector_index *)base;
	if (!index->search_cache_ready)
		return;
	struct vector_binding *binding = vector_binding_find(index, tuple);
	if (binding != NULL && binding->confirmed != confirmed) {
		binding->confirmed = confirmed;
		vector_search_update(index, binding->group, false);
	}
}

void
memtx_vector_index_clear_cache(struct index *base)
{
	auto *index = (struct memtx_vector_index *)base;
	if (index->search_cache_ready)
		vector_search_cache_reset(index);
}

void
memtx_vector_index_gc_tuple(struct index *base, struct tuple *tuple)
{
	auto *index = (struct memtx_vector_index *)base;
	struct vector_binding *binding = vector_binding_find(index, tuple);
	if (binding != NULL)
		vector_binding_remove(index, binding, true);
}

static void
memtx_vector_index_destroy(struct index *base)
{
	struct memtx_vector_index *index = (struct memtx_vector_index *)base;
	assert(index->transient_memory == NULL && index->gc_fiber == NULL);
	vector_search_cache_reset(index);
	ann_quota_memory_reserve(&index->maintenance, 0);
	index->ops->destroy(index->backend);
	for (uint32_t i = 0; i < index->tuples.count; ++i) {
		struct tuple *tuple = (struct tuple *)ann_tuple_map_get(
			&index->tuples, (uint64_t)i + 1);
		if (tuple == NULL)
			continue;
		struct vector_binding *binding =
		vector_binding_find(index, tuple);
		tuple_unref(tuple);
		struct ann_memory memory = index->tuples.memory;
		memory.free(memory.ctx, binding, sizeof(*binding));
	}
	for (uint32_t i = 0; i < index->groups.count; ++i) {
		struct vector_group *group = vector_group_get(index, i + 1);
		if (group == NULL)
			continue;
		ann_vector_unref(group->vector);
		struct ann_memory memory = index->groups.memory;
		memory.free(memory.ctx, group, sizeof(*group));
	}
	ann_tuple_map_destroy(&index->tuples);
	ann_tuple_map_destroy(&index->groups);
	assert(rlist_empty(&index->read_views));
	vector_generation_unref(index->memory_owner);
	assert(rlist_empty(&index->generations));
	assert(index->common_memory.blocks == 0);
	assert(index->vector_memory.blocks == 0);
	free(index);
}

/** Coordinate owners identify rows by primary key in searches and views. */
static bool
memtx_vector_index_depends_on_pk(struct index *)
{
	return true;
}

/** Search width reads the current definition; structural changes rebuild. */
static bool
memtx_vector_index_def_change_requires_rebuild(
	struct index *base, const struct index_def *new_def)
{
	if (memtx_index_def_change_requires_rebuild(base, new_def))
		return true;
	const struct index_opts *old = &base->def->opts;
	const struct index_opts *new_opts = &new_def->opts;
	return old->dimension != new_opts->dimension ||
	       old->vector_distance != new_opts->vector_distance ||
	       old->vector_algorithm != new_opts->vector_algorithm ||
	       old->vector_m != new_opts->vector_m ||
	       old->vector_ef_construction !=
		new_opts->vector_ef_construction;
}

static const struct index_vtab memtx_vector_index_vtab_base = {
	/* .destroy = */ memtx_vector_index_destroy,
	/* .commit_create = */ generic_index_commit_create,
	/* .abort_create = */ generic_index_abort_create,
	/* .commit_modify = */ generic_index_commit_modify,
	/* .commit_drop = */ generic_index_commit_drop,
	/* .update_def = */ generic_index_update_def,
	/* .depends_on_pk = */ memtx_vector_index_depends_on_pk,
	/* .def_change_requires_rebuild = */
	memtx_vector_index_def_change_requires_rebuild,
	/* .size = */ memtx_vector_index_size,
	/* .bsize = */ memtx_vector_index_bsize,
	/* .quantile = */ generic_index_quantile,
	/* .min = */ generic_index_min,
	/* .max = */ generic_index_max,
	/* .random = */ generic_index_random,
	/* .count = */ memtx_vector_index_count,
	/* .get = */ memtx_index_get,
	/* .create_iterator = */ memtx_vector_index_create_iterator,
	/* .create_iterator_with_offset = */
	memtx_vector_index_create_iterator_with_offset,
	/* .create_arrow_stream = */ generic_index_create_arrow_stream,
	/* .create_read_view = */ memtx_vector_index_create_read_view,
	/* .info = */ generic_index_info,
	/* .stat = */ memtx_vector_index_stat,
	/* .compact = */ generic_index_compact,
	/* .reset_stat = */ generic_index_reset_stat,
};

static const struct memtx_index_vtab memtx_vector_index_vtab = {
	/* .base = */ memtx_vector_index_vtab_base,
	/* .get_internal = */ memtx_vector_index_get_internal,
	/* .replace_entry = */ memtx_vector_index_replace_entry,
	/* .delete_entry = */ memtx_vector_index_delete_entry,
	/* .begin_build = */ generic_memtx_index_begin_build,
	/* .reserve = */ generic_memtx_index_reserve,
	/* .build_next = */ generic_memtx_index_build_next,
	/* .end_build = */ generic_memtx_index_end_build,
};

struct index *
memtx_vector_index_new(struct memtx_engine *memtx, struct index_def *def)
{
	assert(def->iid > 0);
	assert(def->key_def->part_count == 1);
	assert(def->key_def->parts[0].type == FIELD_TYPE_EMBEDDING);
	assert(!def->opts.is_unique);

	/* Checked by memtx_space_check_index_def(). */
	assert(def->opts.dimension >= 1 &&
	       def->opts.dimension <= MEMTX_VECTOR_MAX_DIMENSION);

	struct memtx_vector_index *index =
		(struct memtx_vector_index *)xcalloc(1, sizeof(*index));
	index->ops = &ann_usearch_ops;
	rlist_create(&index->generations);
	rlist_create(&index->read_views);
	index->memory_owner = vector_generation_new(index, &memtx->quota);
	index_create(&index->base, (struct engine *)memtx,
		     &memtx_vector_index_vtab.base, def);

	ann_quota_memory_create(&index->common_memory, &memtx->quota);
	ann_quota_memory_create(&index->vector_memory, &memtx->quota);
	ann_quota_memory_create(&index->maintenance, &memtx->quota);
	struct ann_memory common = ann_quota_memory_bind(&index->common_memory);
	ann_tuple_map_create(&index->tuples, &common);
	ann_tuple_map_create(&index->groups, &common);
	struct ann_memory memory = ann_quota_memory_bind(index->memory_owner);
	struct ann_config config = {};
	config.dimension = def->opts.dimension;
	switch (def->opts.vector_distance) {
	case VECTOR_INDEX_DISTANCE_L2:
		config.metric = ANN_L2;
		break;
	case VECTOR_INDEX_DISTANCE_COSINE:
		config.metric = ANN_COSINE;
		break;
	case VECTOR_INDEX_DISTANCE_IP:
		config.metric = ANN_IP;
		break;
	default:
		unreachable();
	}
	struct ann_hnsw_config algorithm = {
		def->opts.vector_m,
		def->opts.vector_ef_construction,
		def->opts.vector_ef_search,
	};
	config.algorithm = &algorithm;
	enum ann_status status = index->ops->create(&config, &memory,
							  &index->backend);
	if (vector_index_diag(status, "init") != 0) {
		index_unref(&index->base);
		return NULL;
	}

	index->dimension = def->opts.dimension;
	index->metric = config.metric;
	index->generation = ++vector_generation_next;
	return &index->base;
}
