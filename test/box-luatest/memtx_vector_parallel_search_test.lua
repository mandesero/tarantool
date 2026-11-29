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
        for i = 10, 73 do
            s:insert{i, embedding.new({i, 0}), 2}
        end
        if mvcc then
            box.internal.memtx_tx_gc(1000)
        end
        for _ = 1, 24 do
            s.index.vec:search({0, 0}, {limit = 2})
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
    end, {t.tarantool.is_debug_build()})
end)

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
        local bit = require('bit')
        local ffi = require('ffi')
        local fiber = require('fiber')
        local fio = require('fio')
        ffi.cdef([[
            int mkfifo(const char *path, unsigned int mode);
            int open(const char *path, int flags, ...);
            int close(int fd);
        ]])
        local idx = box.space.vector_parallel_search.index.vec
        local parallel = idx:stat().search.parallel
        local paths, blockers = {}, {}
        for i = 1, box.cfg.worker_pool_threads do
            local path = fio.pathjoin(fio.cwd(), 'vector-worker-' .. i)
            t.assert_equals(ffi.C.mkfifo(path, tonumber('600', 8)), 0)
            paths[i] = path
            blockers[i] = fiber.create(function()
                local pipe = assert(fio.open(path, {'O_RDONLY'}))
                pipe:close()
            end)
            blockers[i]:set_joinable(true)
        end
        local deadline = fiber.create(function()
            idx:search({0, 0}, {limit = 1, timeout = 0.01})
        end)
        deadline:set_joinable(true)
        local cancelled = fiber.create(function()
            idx:search({0, 0}, {limit = 1, timeout = 3})
        end)
        cancelled:set_joinable(true)
        cancelled:cancel()
        local timeout_ok, timeout_err, cancel_ok, cancel_err
        timeout_ok, timeout_err = deadline:join(1)
        cancel_ok, cancel_err = cancelled:join(1)
        local pinned_while_pool_blocked = idx:stat().memory.read_views
        -- Unblock the pool before asserting, including on a regression.
        local flags = bit.bor(fio.c.flag.O_WRONLY, fio.c.flag.O_NONBLOCK)
        for i, path in ipairs(paths) do
            t.helpers.retrying({timeout = 3}, function()
                local fd = ffi.C.open(path, flags)
                t.assert_ge(fd, 0)
                ffi.C.close(fd)
            end)
            t.assert(blockers[i]:join())
            fio.unlink(path)
        end
        t.assert_not(timeout_ok)
        t.assert_equals(timeout_err.code, box.error.VECTOR_TIMEOUT)
        t.assert_not(cancel_ok)
        t.assert_equals(cancel_err.type, 'FiberIsCancelled')
        t.assert_equals(idx:stat().search.parallel, parallel + 2)
        t.assert_equals(pinned_while_pool_blocked, 0)
        t.helpers.retrying({timeout = 3}, function()
            t.assert_equals(idx:stat().memory.read_views, 0)
        end)
    end)
end

g.test_readers_keep_graph_and_tuples_across_commit = function(cg)
    t.tarantool.skip_if_not_debug()
    cg.server:exec(function()
        local embedding = require('embedding')
        local fiber = require('fiber')
        local s = box.space.vector_parallel_search
        local idx = s.index.vec
        local before = idx:stat().search.parallel
        local inject = box.error.injection.set
        inject('ERRINJ_VECTOR_SEARCH_DELAY', true)
        local result, distances, selected, filtered
        local reader = fiber.new(function()
            local rows, _, scores = idx:search({0, 0}, {
                limit = 2, timeout = 10, with_distance = true,
            })
            result, distances = rows, scores
        end)
        reader:set_joinable(true)
        local selector = fiber.new(function()
            selected = idx:select({{0, 0}}, {iterator = 'neighbor', limit = 2})
        end)
        selector:set_joinable(true)
        local filtered_reader = fiber.new(function()
            filtered = idx:search({0, 0}, {
                limit = 2, timeout = 10,
                filter = {field = 'bucket', values = {1}},
            })
        end)
        filtered_reader:set_joinable(true)
        t.helpers.retrying({timeout = 2}, function()
            t.assert_equals(idx:stat().search.parallel, before + 3)
            t.assert_equals(result, nil)
            t.assert_equals(selected, nil)
            t.assert_equals(filtered, nil)
        end)

        local previous = {{1, embedding.new({0, 0}), 1},
                          {2, embedding.new({1, 0}), 1}}
        box.atomic(function()
            -- Changing only the payload gives the first label a new tuple.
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
        inject('ERRINJ_VECTOR_SEARCH_DELAY', false)
        t.assert_equals({reader:join()}, {true})
        t.assert_equals({selector:join()}, {true})
        t.assert_equals({filtered_reader:join()}, {true})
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
        -- Start with a cache root that fits in a single leaf.
        s:truncate()
        local idx = s.index.vec
        local opts = {limit = 2, timeout = 10, with_distance = true,
                      filter = {field = 'bucket', values = {1}}}
        local tail = {195, embedding.new({0.25, 0}), 1}
        local inserted = {4, embedding.new({0.5, 0}), 1}
        local first = {1, embedding.new({0, 0}), 1}
        local second = {2, embedding.new({1, 0}), 1}
        local readers = {}
        local inject = box.error.injection.set
        s:insert{1, embedding.new({0, 0}), 5}
        s:update({1}, {{'=', 3, 1}})
        s:insert(second)
        s:insert{3, embedding.new({1, 0}), 2}
        if mvcc then
            box.internal.memtx_tx_gc(1000)
        end
        for _ = 1, 24 do
            idx:search({0, 0}, opts)
        end
        local builds = idx:stat().search.visibility_builds
        t.assert_equals(builds, 1)
        local function pin_reader(expected_rows, expected_distances)
            if mvcc then
                box.internal.memtx_tx_gc(1000)
            end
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
            for i = 10, tail[1] - 1 do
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
        box.rollback()
        t.assert_equals(idx:stat().search.parallel, before)
        pin_reader({tail, inserted}, {0.0625, 0.25})

        box.atomic(function()
            s:update({1}, {{'=', 3, 1}})
            s:update({tail[1]}, {{'=', 3, 2}})
        end)
        pin_reader({first, inserted}, {0, 0.25})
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
            else
                fiber.sleep(timeout)
            end
            inject('ERRINJ_VECTOR_SEARCH_DELAY', false)
            local ok, err = reader:join()
            t.assert_not(ok)
            if cancel then
                t.assert_equals(err.type, 'FiberIsCancelled')
            else
                t.assert_equals(err.code, box.error.VECTOR_TIMEOUT)
            end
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
        t.assert_equals(idx:stat().search.parallel, before)
        inject('ERRINJ_WAL_DELAY', false)
        t.assert_equals({writer:join()}, {true})
        t.assert_equals(idx:search({0, 0}, {limit = 1}), {s:get{2}})
    end)
end
