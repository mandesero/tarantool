local checks = require('checks')
local checker = require('internal.ssl_certificate')

local function register(name, callback)
    checks('string', 'function')
    assert(name ~= '', 'Certificate source name must not be empty')
    -- app.file runs again on config:reload().
    local key = 'application:' .. name
    checker.unregister_discovery(key)
    checker.register_discovery(key, function(_, records, add)
        local paths = callback()
        assert(type(paths) == 'table', 'Certificate source must return a list')
        local count = 0
        for index, path in pairs(paths) do
            assert(type(index) == 'number' and index >= 1 and
                   index % 1 == 0 and index <= #paths and
                   type(path) == 'string' and path ~= '',
                   'Certificate source must return non-empty paths')
            count = count + 1
            add(records, path, name)
        end
        assert(count == #paths, 'Certificate source must return a dense list')
    end)
    checker.request_check('registration')
end

local function unregister(name)
    checks('string')
    if not checker.unregister_discovery('application:' .. name) then
        return false
    end
    checker.request_check('registration')
    return true
end

return {
    register = register,
    unregister = unregister,
}
