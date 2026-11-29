local server = require('luatest.server')
local t = require('luatest')

local g = t.group('memtx_vector_parallel_search', {
    {mvcc = false},
    {mvcc = true},
})

g.before_all(function(cg)
    cg.server = server:new({box_cfg = {
        memtx_use_mvcc_engine = cg.params.mvcc,
        worker_pool_threads = 4,
    }})
    cg.server:start()
end)

g.after_all(function(cg)
    cg.server:drop()
end)

g.before_each(function(cg)
    cg.server:exec(function(mvcc)
        local embedding = require('embedding')
        local s = box.schema.space.create('vector_parallel_search')
        s:format({{name = 'id', type = 'unsigned'},
                  {name = 'vec', type = 'embedding'},
                  {name = 'bucket', type = 'unsigned'}})
        s:create_index('pk')
        s:create_index('vec', {type = 'vector', dimension = 2, distance = 'l2',
                               unique = false, parts = {{2, 'embedding'}}})
        s:insert{1, embedding.new({0, 0}), 5}
        s:update({1}, {{'=', 3, 1}})
        s:insert{2, embedding.new({1, 0}), 1}
        s:insert{3, embedding.new({1, 0}), 2}
        s:insert{10, embedding.new({10, 0}), 2}
        if mvcc then
            box.internal.memtx_tx_gc(1000)
        end
        for _ = 1, 24 do
            s.index.vec:search({0, 0}, {limit = 2})
            if s.index.vec:stat().search.visibility_builds > 0 then break end
        end
    end, {cg.params.mvcc})
end)

g.after_each(function(cg)
    cg.server:exec(function(debug)
        if debug then
            box.error.injection.set('ERRINJ_VECTOR_SEARCH_DELAY', false)
            box.error.injection.set('ERRINJ_VECTOR_SEARCH_CACHE_OOM', false)
            box.error.injection.set('ERRINJ_WAL_DELAY', false)
            box.error.injection.set('ERRINJ_VECTOR_WORK_LIMIT', -1)
        end
        box.space.vector_parallel_search:drop()
        if box.func.vector_pause_replace ~= nil then
            box.func.vector_pause_replace:drop()
            rawset(_G, 'vector_pause', nil)
        end
    end, {t.tarantool.is_debug_build()})
end)

g.test_fresh_index_stays_on_tx = function(cg)
    cg.server:exec(function(mvcc)
        local s = box.space.vector_parallel_search
        s:truncate()
        local idx = s.index.vec
        local function search()
            return idx:search({0, 0}, {limit = 1})
        end
        local before = idx:stat().search
        box.atomic(function() t.assert_equals(search(), {}) end)
        local work = idx:stat().search.work - before.work
        t.assert_gt(work, 0)
        for _ = 1, 20 do t.assert_equals(search(), {}) end
        local empty = idx:stat().search
        t.assert_equals(empty.work - before.work, 21 * work)
        t.assert_equals(empty.parallel, before.parallel)
        t.assert_equals(empty.visibility_builds, before.visibility_builds)

        local tuple = s:insert{1, require('embedding').new({0, 0}), 1}
        if mvcc then box.internal.memtx_tx_gc(1000) end
        for _ = 1, 20 do t.assert_equals(search(), {tuple}) end
        local populated = idx:stat().search.parallel
        t.assert_gt(populated, empty.parallel)
        s:delete{1}
        if mvcc then box.internal.memtx_tx_gc(1000) end
        t.assert_equals(search(), {})
        t.assert_equals(idx:stat().search.parallel, populated + 1)
    end, {cg.params.mvcc})
end

g.test_network_select_uses_worker = function(cg)
    local net = cg.server.net_box
    local idx = net.space.vector_parallel_search.index.vec
    local before = cg.server:exec(function()
        return box.space.vector_parallel_search.index.vec:stat().search.parallel
    end)
    local rows = idx:select({{0, 0}}, {iterator = 'neighbor', limit = 2})
    t.assert_equals({rows[1][1], rows[2][1]}, {1, 2})
    cg.server:exec(function(previous)
        local idx = box.space.vector_parallel_search.index.vec
        t.assert_equals(idx:stat().search.parallel, previous + 1)
    end, {before})
end

g.test_queued_readers_stop_before_workers_are_free = function(cg)
    cg.server:exec(function()
        local blocked = require('test.box.lua.with_blocked_worker_pool')
        local fiber = require('fiber')
        local idx = box.space.vector_parallel_search.index.vec
        local parallel = idx:stat().search.parallel
        blocked(function()
            local deadline = fiber.create(function()
                fiber.self():set_joinable(true)
                idx:search({0, 0}, {limit = 1, timeout = 0.1})
            end)
            local cancelled = fiber.create(function()
                fiber.self():set_joinable(true)
                idx:search({0, 0}, {limit = 1, timeout = 3})
            end)
            cancelled:cancel()
            local timeout_ok, timeout_err = deadline:join(1)
            local cancel_ok, cancel_err = cancelled:join(1)
            t.assert_not(timeout_ok)
            t.assert_equals(timeout_err.code, box.error.VECTOR_TIMEOUT)
            t.assert_not(cancel_ok)
            t.assert_equals(cancel_err.type, 'FiberIsCancelled')
            t.assert_equals(idx:stat().search.parallel, parallel + 2)
            t.assert_equals(idx:stat().memory.read_views, 0)
        end)
        t.helpers.retrying({timeout = 3}, function()
            t.assert_equals(idx:stat().memory.read_views, 0)
        end)
    end)
end

g.test_readers_keep_graph_and_tuples_across_commit = function(cg)
    cg.server:exec(function()
        local blocked = require('test.box.lua.with_blocked_worker_pool')
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local before = idx:stat().search.parallel
        local previous = {{1, embedding.new({0, 0}), 1},
                          {2, embedding.new({1, 0}), 1}}
        local result, distances, selected, filtered
        local readers = {}
        local function start(f)
            table.insert(readers, fiber.create(function()
                fiber.self():set_joinable(true)
                f()
            end))
        end
        blocked(function()
            start(function()
                local rows, _, scores = idx:search({0, 0}, {
                    limit = 2, timeout = 10, with_distance = true,
                })
                result, distances = rows, scores
            end)
            start(function()
                selected = idx:select({{0, 0}}, {iterator = 'neighbor',
                                                 limit = 2})
            end)
            start(function()
                filtered = idx:search({0, 0}, {
                    limit = 2, timeout = 10,
                    filter = {field = 'bucket', values = {1}},
                })
            end)
            t.assert_equals(idx:stat().search.parallel, before + 3)
            box.atomic(function()
                s:update({1}, {{'=', 3, 3}})
                s:delete{2}
                s:insert{4, embedding.new({0, 0}), 1}
            end)
            box.internal.memtx_tx_gc(1000)
            local reusable = idx:stat().slots.reusable
            t.assert_gt(reusable, 0)
            s:insert{5, embedding.new({4, 0}), 2}
            t.assert_equals(idx:stat().slots.reusable, reusable - 1)
            collectgarbage()
        end)
        for _, reader in ipairs(readers) do
            t.assert_equals({reader:join(10)}, {true})
        end
        t.assert_equals(result, previous)
        t.assert_equals(distances, {0, 1})
        t.assert_equals(selected, previous)
        t.assert_equals(filtered, previous)
        t.assert_equals(idx:search({0, 0}, {limit = 2}), {s:get{1}, s:get{4}})
        t.assert_equals(idx:search({0, 0}, {
            limit = 2, filter = {field = 'bucket', values = {1}},
        }), {s:get{4}})
    end)
end

g.test_visibility_cache_advances_with_held_readers = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function(mvcc)
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local opts = {limit = 2, timeout = 10, with_distance = true,
                      filter = {field = 'bucket', values = {1}}}
        local tail = {195, embedding.new({0.25, 0}), 1}
        local inserted = {4, embedding.new({0.5, 0}), 1}
        local first = {1, embedding.new({0, 0}), 1}
        local second = {2, embedding.new({1, 0}), 1}
        local readers = {}
        local inject = box.error.injection.set
        local builds = idx:stat().search.visibility_builds
        t.assert_equals(builds, 1)
        local function pin_reader(expected_rows, expected_distances)
            local before = idx:stat().search.parallel
            local reader = {expected_rows = expected_rows,
                            expected_distances = expected_distances}
            reader.fiber = fiber.new(function()
                fiber.self():set_max_slice(10)
                local rows, _, distances = idx:search({0, 0}, opts)
                reader.rows, reader.distances = rows, distances
            end)
            reader.fiber:set_joinable(true)
            table.insert(readers, reader)
            t.helpers.retrying({timeout = 2}, function()
                local stat = idx:stat().search
                t.assert_equals(stat.parallel, before + 1)
                t.assert_equals(stat.visibility_builds, builds)
                t.assert_equals(reader.rows, nil)
            end)
        end

        inject('ERRINJ_VECTOR_SEARCH_DELAY', true)
        pin_reader({first, second}, {0, 1})
        box.atomic(function()
            s:update({1}, {{'=', 3, 2}})
            s:delete{2}
            s:insert(inserted)
            -- Grow beyond multiple 64-entry leaves of the visibility cache.
            for i = 11, tail[1] - 1 do
                s:insert{i, embedding.new({i, 0}), 2}
            end
            s:insert(tail)
        end)
        pin_reader({tail, inserted}, {0.0625, 0.25})

        local rolled_back = {5, embedding.new({0, 0}), 1}
        local before = idx:stat().search.parallel
        box.begin()
        s:update({tail[1]}, {{'=', 3, 2}})
        s:delete{4}
        s:insert(rolled_back)
        t.assert_equals(idx:search({0, 0}, opts), {rolled_back})
        if mvcc then
            pin_reader({tail, inserted}, {0.0625, 0.25})
            before = before + 1
        end
        box.rollback()
        t.assert_equals(idx:stat().search.parallel, before)
        pin_reader({tail, inserted}, {0.0625, 0.25})

        box.atomic(function()
            s:update({1}, {{'=', 3, 1}})
            s:update({tail[1]}, {{'=', 3, 2}})
        end)
        pin_reader({first, inserted}, {0, 0.25})
        local generation = idx:stat().hnsw.generation
        idx:rebuild()
        t.assert_gt(idx:stat().hnsw.generation, generation)
        inject('ERRINJ_VECTOR_SEARCH_DELAY', false)

        for _, reader in ipairs(readers) do
            t.assert_equals({reader.fiber:join()}, {true})
            t.assert_equals(reader.rows, reader.expected_rows)
            t.assert_equals(reader.distances, reader.expected_distances)
        end
    end, {cg.params.mvcc})
end

g.test_visibility_cache_oom_keeps_old_and_new_reads_correct = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function(mvcc)
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local inject = box.error.injection.set
        local before = idx:stat().search.parallel
        local previous, result = {1, embedding.new({0, 0}), 1}, nil
        inject('ERRINJ_VECTOR_ALLOC', 0)
        local ok, rows = pcall(idx.search, idx, {0, 0}, {limit = 1})
        inject('ERRINJ_VECTOR_ALLOC', -1)
        t.assert(ok, rows)
        t.assert_equals(rows, {previous})
        t.assert_equals(idx:stat().search.parallel, before)
        t.assert_equals(idx:stat().memory.read_views, 0)
        inject('ERRINJ_VECTOR_SEARCH_DELAY', true)
        local reader = fiber.new(function()
            result = idx:search({0, 0}, {limit = 1, timeout = 10})
        end)
        reader:set_joinable(true)
        t.helpers.retrying({timeout = 2}, function()
            t.assert_equals(idx:stat().search.parallel, before + 1)
        end)

        inject('ERRINJ_VECTOR_SEARCH_CACHE_OOM', true)
        local updated = s:update({1}, {{'=', 3, 2}})
        inject('ERRINJ_VECTOR_SEARCH_CACHE_OOM', false)
        t.assert_equals(updated, {1, embedding.new({0, 0}), 2})
        if mvcc then
            box.internal.memtx_tx_gc(1000)
        end
        inject('ERRINJ_VECTOR_SEARCH_DELAY', false)
        for _ = 1, 24 do
            t.assert_equals(idx:search({0, 0}, {limit = 1}), {updated})
        end
        t.assert_equals(idx:stat().search.parallel, before + 1)
        t.assert_equals({reader:join()}, {true})
        t.assert_equals(result, {previous})
        t.assert_equals(idx:stat().memory.read_views, 0)
    end, {cg.params.mvcc})
end

g.test_reader_keeps_snapshot_after_index_replacement = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local before = idx:stat().search.parallel
        local inject = box.error.injection.set
        inject('ERRINJ_VECTOR_SEARCH_DELAY', true)
        local result, selected
        local reader = fiber.new(function()
            result = idx:search({0, 0}, {limit = 1, timeout = 10})
        end)
        reader:set_joinable(true)
        local selector = fiber.new(function()
            selected = idx:select({{0, 0}}, {iterator = 'neighbor', limit = 2})
        end)
        selector:set_joinable(true)
        t.helpers.retrying({timeout = 2}, function()
            t.assert_equals(idx:stat().search.parallel, before + 2)
        end)
        idx:drop()
        s:delete{1}
        local replacement = s:create_index('vec', {
            type = 'vector', dimension = 2, distance = 'l2',
            unique = false, parts = {{2, 'embedding'}},
        })
        inject('ERRINJ_VECTOR_SEARCH_DELAY', false)
        t.assert_equals({reader:join()}, {true})
        t.assert_equals({selector:join()}, {true})
        t.assert_equals(selected, {})
        t.assert_equals(result, {{1, embedding.new({0, 0}), 1}})
        t.assert_equals(replacement:search({0, 0}, {limit = 1}), {s:get{2}})
    end)
end

g.test_reader_keeps_cancellation_and_deadline = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local inject = box.error.injection.set
        for _, cancel in ipairs({true, false}) do
            local before = idx:stat().search.parallel
            local timeout = cancel and 10 or 0.5
            inject('ERRINJ_VECTOR_SEARCH_DELAY', true)
            local reader = fiber.new(function()
                idx:search({0, 0}, {limit = 1, timeout = timeout})
            end)
            reader:set_joinable(true)
            t.helpers.retrying({timeout = 2}, function()
                t.assert_equals(idx:stat().search.parallel, before + 1)
            end)
            if cancel then
                reader:cancel()
            end
            local ok, err = reader:join(3)
            inject('ERRINJ_VECTOR_SEARCH_DELAY', false)
            t.assert_not(ok)
            if cancel then
                t.assert_equals(err.type, 'FiberIsCancelled')
            else
                t.assert_equals(err.code, box.error.VECTOR_TIMEOUT)
            end
            t.assert_equals(idx:stat().memory.read_views, 0)
        end
        idx:rebuild()
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {s:get{1}})
    end)
end

g.test_filter_and_explicit_transaction_preserve_visibility = function(cg)
    cg.server:exec(function()
        local embedding = require('embedding')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local before = idx:stat().search.parallel
        t.assert_equals(idx:search({0, 0}, {
            limit = 2, filter = {field = 'bucket', values = {2}},
        }), {s:get{3}, s:get{10}})
        t.assert_equals(idx:stat().search.parallel, before + 1)
        box.begin()
        s:delete{1}
        s:insert{4, embedding.new({0, 0}), 1}
        t.assert_equals(idx:search({0, 0}, {limit = 2}), {s:get{4}, s:get{2}})
        box.rollback()
        t.assert_equals(idx:stat().search.parallel, before + 1)
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {s:get{1}})
    end)
end

g.test_parallel_work_limit = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local idx = box.space.vector_parallel_search.index.vec
        local before = idx:stat().search.parallel
        local inject = box.error.injection.set
        inject('ERRINJ_VECTOR_WORK_LIMIT', 3)
        local ok, err = pcall(idx.search, idx, {0, 0}, {limit = 1})
        inject('ERRINJ_VECTOR_WORK_LIMIT', -1)
        t.assert_not(ok)
        t.assert_equals(err.code, box.error.VECTOR_WORK_LIMIT)
        t.assert_equals(idx:stat().search.parallel, before + 1)
        t.assert_equals(idx:stat().memory.read_views, 0)
    end)
end

g.test_mvcc_autocommit_with_retained_delete = function(cg)
    t.skip_if(not cg.params.mvcc, 'requires an MVCC read view')
    cg.server:exec(function()
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local function search()
            return idx:search({0, 0}, {limit = 1})
        end
        local old = s:get{1}
        local release = fiber.channel(1)
        local snapshot
        local reader = fiber.create(function()
            fiber.self():set_joinable(true)
            box.begin()
            t.assert_equals(search(), {old})
            assert(release:get(10))
            snapshot = search()
            box.rollback()
        end)
        s:delete{1}
        box.internal.memtx_tx_gc(1000)
        t.assert_gt(idx:stat().versions.retained, 0)
        local before = idx:stat().search
        t.assert_equals(search(), {s:get{2}})
        local after = idx:stat().search
        t.assert_equals(after.parallel, before.parallel + 1)

        -- Compare work on the same graph and visible tuples.
        box.begin()
        t.assert_equals(search(), {s:get{2}})
        box.rollback()
        local tx = idx:stat().search
        t.assert_equals(tx.parallel, after.parallel)
        t.assert_equals(tx.work - after.work, after.work - before.work)

        local new = s:insert{1, old[2], 7}
        t.assert_equals(search(), {new})
        t.assert_equals(idx:stat().search.parallel, after.parallel + 1)
        t.assert_equals(idx:stat().search.visibility_builds,
                        before.visibility_builds)
        release:put(true)
        t.assert_equals({reader:join(10)}, {true})
        t.assert_equals(snapshot, {old})
        t.assert_equals(search(), {s:get{1}})
    end)
end

g.test_mvcc_search_during_functional_index_replace = function(cg)
    t.skip_if(not cg.params.mvcc, 'requires a yielding MVCC statement')
    cg.server:exec(function()
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local gate = fiber.channel()
        box.schema.func.create('vector_pause_replace', {
            body = [[function(tuple)
                local gate = rawget(_G, 'vector_pause')
                if gate and tuple[1] == 99 then
                    rawset(_G, 'vector_pause', nil)
                    assert(gate:get(10))
                end
                return {tuple[1]}
            end]],
            is_deterministic = true, is_sandboxed = false,
        })
        s:create_index('func', {func = 'vector_pause_replace',
                                parts = {{1, 'unsigned'}}})
        local function search() return idx:search({3, 0}, {limit = 1}) end
        for _ = 1, 16 do search() end
        local before = idx:stat().search.parallel
        rawset(_G, 'vector_pause', gate)
        local writer = fiber.create(function()
            fiber.self():set_joinable(true)
            box.begin()
            s:insert{99, require('embedding').new({3, 0}), 1}
            box.rollback()
        end)
        t.assert_equals(rawget(_G, 'vector_pause'), nil)
        local rows = search()
        box.begin()
        t.assert_equals(search(), rows)
        box.rollback()
        t.assert_equals(idx:stat().search.parallel, before)
        t.assert(gate:put(true, 10))
        t.assert_equals({writer:join(10)}, {true})
        t.assert_equals(search(), {s:get{2}})
        t.assert_equals(idx:stat().search.parallel, before + 1)
    end)
end

g.test_mvcc_autocommit_ignores_prepared_write = function(cg)
    t.skip_if(not cg.params.mvcc, 'requires MVCC isolation levels')
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local cold = s:create_index('cold', {
            type = 'vector', dimension = 2, distance = 'l2',
            unique = false, parts = {{2, 'embedding'}},
        })
        for _ = 1, 16 do idx:search({0, 0}, {limit = 1}) end
        local before = idx:stat().search.parallel
        local previous, expected = s:get{1}, {1, embedding.new({2, 0}), 3}
        local inject = box.error.injection.set
        inject('ERRINJ_WAL_DELAY', true)
        local writer = fiber.create(function()
            s:replace(expected)
        end)
        writer:set_joinable(true)
        box.begin({txn_isolation = 'read-committed'})
        t.assert_equals(s:get{1}, expected)
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {s:get{2}})
        box.rollback()
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {previous})
        t.assert_equals(idx:stat().search.parallel, before + 1)
        -- First capture while both the old and prepared tuples exist.
        for _ = 1, 16 do
            t.assert_equals(cold:search({0, 0}, {limit = 1}), {previous})
        end
        t.assert_gt(cold:stat().search.parallel, 0)
        inject('ERRINJ_WAL_DELAY', false)
        t.assert_equals({writer:join()}, {true})
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {s:get{2}})
        t.assert_equals(cold:search({0, 0}, {limit = 1}), {s:get{2}})
    end)
end

g.test_mvcc_worker_after_secondary_ddl = function(cg)
    t.skip_if(not cg.params.mvcc, 'requires MVCC')
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local new = {42, require('embedding').new({0, 0}), 42}
        local inject = box.error.injection.set
        inject('ERRINJ_WAL_DELAY', true)
        local writer = fiber.create(function()
            fiber.self():set_joinable(true)
            s:insert(new)
        end)
        local ddl = fiber.create(function()
            fiber.self():set_joinable(true)
            s:create_index('bucket', {parts = {{3, 'unsigned'}},
                                      unique = false})
        end)
        t.helpers.retrying({timeout = 5}, function()
            t.assert(box.space.vector_parallel_search.index.bucket)
        end)
        s = box.space.vector_parallel_search
        local idx = s.index.vec
        local before = idx:stat().search.parallel
        local opts = {limit = 1, filter = {field = 'bucket', values = {42}}}
        -- DDL discarded the old stories while preserving the physical index.
        for _ = 1, 16 do
            t.assert_equals(idx:search({0, 0}, opts), {s:get{42}})
        end
        t.assert_gt(idx:stat().search.parallel, before)
        inject('ERRINJ_WAL_DELAY', false)
        t.assert_equals({writer:join(10)}, {true})
        t.assert_equals({ddl:join(10)}, {true})
        t.assert_equals(idx:search({0, 0}, opts), {new})
    end)
end
