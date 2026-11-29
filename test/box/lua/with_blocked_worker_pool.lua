local bit = require('bit')
local ffi = require('ffi')
local fiber = require('fiber')
local fio = require('fio')
local t = require('luatest')

ffi.cdef([[
    int mkfifo(const char *path, unsigned int mode);
    int open(const char *path, int flags, ...);
    int close(int fd);
]])

-- All opens wait on one FIFO. Keep its writer open until even readers
-- queued behind other work have started and closed their handles.
return function(run)
    local path = fio.pathjoin(fio.cwd(), 'blocked-worker-pool.fifo')
    t.assert_equals(ffi.C.mkfifo(path, tonumber('600', 8)), 0)
    local blockers = {}
    local ok, err = pcall(function()
        for _ = 1, box.cfg.worker_pool_threads do
            table.insert(blockers, fiber.create(function()
                fiber.self():set_joinable(true)
                assert(fio.open(path, {'O_RDONLY'})):close()
            end))
        end
        run()
    end)

    if #blockers > 0 then
        local fd
        local flags = bit.bor(fio.c.flag.O_WRONLY, fio.c.flag.O_NONBLOCK)
        t.helpers.retrying({}, function()
            fd = ffi.C.open(path, flags)
            t.assert_ge(fd, 0)
        end)
        for _, blocker in ipairs(blockers) do
            local unblocked, reason = blocker:join()
            if ok and not unblocked then ok, err = false, reason end
        end
        ffi.C.close(fd)
    end
    fio.unlink(path)
    if not ok then error(err, 0) end
end
