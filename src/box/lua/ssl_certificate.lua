local checks = require('checks')
local clock = require('clock')
local datetime = require('datetime')
local digest = require('digest')
local fiber = require('fiber')
local fio = require('fio')
local log = require('log')
local uri = require('uri')

local CHECK_INTERVAL = 12 * 60 * 60
local EXPIRY_WARNING_PERIOD = 30 * 24 * 60 * 60
-- Include one polling interval to guarantee that the alert is present no
-- later than EXPIRY_WARNING_PERIOD before the certificate expires.
local ALERT_THRESHOLD = CHECK_INTERVAL + EXPIRY_WARNING_PERIOD

local function scalar(value)
    if type(value) == 'table' then
        value = value[1]
    end
    if type(value) ~= 'string' or value == '' then
        return nil
    end
    return value
end

local function add(records, path, component)
    path = scalar(path)
    if path == nil then
        return
    end
    path = fio.abspath(path)
    local record = records[path]
    if record == nil then
        record = {components = {}}
        records[path] = record
    end
    record.components[component] = true
end

local function alert_key(path)
    return 'certificate_' .. digest.sha256_hex(path):sub(1, 16)
end

local function certificate_paths(parsed)
    local params = parsed and parsed.params
    if params ~= nil and scalar(params.transport) == 'ssl' then
        return scalar(params.ssl_cert_file), scalar(params.ssl_ca_file)
    end
end

local function add_uris(records, endpoints, component)
    if endpoints == nil then
        return
    end
    for _, parsed in ipairs(assert(uri.parse_many(endpoints))) do
        local cert, ca = certificate_paths(parsed)
        add(records, cert, component)
        add(records, ca, component)
    end
end

local function read_expiration(path)
    checks('string')
    local fh, err = fio.open(path, {'O_RDONLY'})
    if fh == nil then
        return nil, tostring(err)
    end
    local chunks = {}
    while true do
        local chunk
        chunk, err = fh:read(4096)
        if chunk == nil or chunk == '' then
            break
        end
        table.insert(chunks, chunk)
    end
    local ok, close_err = fh:close()
    if err ~= nil then
        return nil, tostring(err)
    end
    if not ok then
        return nil, tostring(close_err)
    end
    local data = table.concat(chunks)
    local certs, err = box.internal.ssl_cert_info_parse(data)
    if certs == nil then
        return nil, tostring(err)
    end
    local expiration = certs[1].expiration
    for _, cert in ipairs(certs) do
        expiration = math.min(expiration, cert.expiration)
        cert.valid_until = datetime.new({
            timestamp = cert.expiration, tzoffset = 0,
        }):format()
    end
    return expiration, nil, certs
end

local function sorted_components(components)
    local result = {}
    for component in pairs(components) do
        table.insert(result, component)
    end
    table.sort(result)
    return result
end

-- Each consumer owns its alert namespace and checker fiber.
local function new(opts)
    checks({
        discover = 'function',
        new_alerts = 'function',
        on_change = '?function',
        log_errors = '?boolean',
        fiber_name = '?string',
    })
    local config
    local alerts
    local checker_fiber
    local alert_keys = {}
    local snapshot
    local CHECKER_ALERT_KEY = 'checker_failure'

    local function discover(pool_only)
        local records = {}
        local failures = opts.discover(config, records, add, pool_only)
        return records, failures or {}
    end

    local function update_alert(path, record, expiration, err, now)
        local key = alert_key(path)
        local components = sorted_components(record.components)
        local usage = (' (components: %s)')
            :format(table.concat(components, ', '))
        if err ~= nil then
            return key, alerts:set(key, {
                message = ('Unable to check SSL certificate %q: %s%s')
                    :format(path, err, usage),
                path = path,
                components = components,
            })
        end
        if expiration - now > ALERT_THRESHOLD then
            return nil, false
        end
        local expired = expiration <= now
        local message = ('SSL certificate %q %s at %s%s'):format(
            path, expired and 'expired' or 'expires',
            datetime.new({timestamp = expiration, tzoffset = 0}):format(),
            usage)
        return key, alerts:set(key, {
            message = message,
            path = path,
            expiration_timestamp = expiration,
            components = components,
        })
    end

    local check_lock = fiber.channel(1)
    local checking
    local next_check = 0

    local function check_impl(now)
        checks('?number')
        -- Pool activity must not postpone the periodic full check.
        local pool_only = checking == checker_fiber and
                          clock.monotonic() < next_check
        if not pool_only then
            next_check = clock.monotonic() + CHECK_INTERVAL
        end
        local records, failures = discover(pool_only)
        now = now or clock.time()
        local next_snapshot = {files = {}, success = next(failures) == nil}
        local next_alert_keys = {}
        local alerts_changed = false
        for name, err in pairs(failures) do
            local key = 'discovery_' .. digest.sha256_hex(name)
            next_alert_keys[key] = true
            alerts_changed = alerts:set(key, {
                message = ('Unable to discover SSL certificates from %q: %s')
                    :format(name, err),
            }) or alerts_changed
        end
        for path, record in pairs(records) do
            local expiration, err, certificates = read_expiration(path)
            next_snapshot.files[path] = {
                certificates = certificates or {},
                success = certificates ~= nil,
                last_check = clock.time(),
            }
            if certificates == nil then
                next_snapshot.success = false
            end
            local key, changed = update_alert(path, record, expiration, err,
                                              now)
            alerts_changed = alerts_changed or changed
            if key ~= nil then
                next_alert_keys[key] = true
            end
        end
        for key in pairs(alert_keys) do
            if not next_alert_keys[key] then
                alerts_changed = alerts:unset(key) or alerts_changed
            end
        end
        alert_keys = next_alert_keys
        if alerts_changed and opts.on_change ~= nil then
            opts.on_change(config)
        end
        next_snapshot.last_check = clock.time()
        snapshot = next_snapshot
    end

    local function check(now)
        check_lock:put(true)
        checking = fiber.self()
        local ok, err = pcall(check_impl, now)
        checking = nil
        check_lock:get()
        if not ok then
            snapshot = {files = {}, success = false, last_check = clock.time()}
            error(err, 0)
        end
    end

    local function set_status_noexcept()
        if opts.on_change ~= nil then
            pcall(opts.on_change, config)
        end
    end

    local function check_noexcept(now)
        checks('?number')
        local ok, err = pcall(check, now)
        if ok then
            local unset_ok, changed = pcall(alerts.unset, alerts,
                                           CHECKER_ALERT_KEY)
            if unset_ok and changed then
                set_status_noexcept()
            end
            return snapshot.success
        end
        if opts.log_errors ~= false then
            log.error('Failed to check SSL certificate expiration: %s', err)
        end
        local message = ('Unable to run SSL certificate checker: %s')
            :format(err)
        local set_ok, changed = pcall(alerts.set, alerts, CHECKER_ALERT_KEY, {
            message = message,
        })
        if set_ok and changed then
            set_status_noexcept()
        end
        return false
    end

    -- Coalesce changes and process them outside the caller's fiber.
    local refresh = fiber.channel(1)
    local function request_check(reason)
        if checker_fiber == nil then
            return
        end
        if reason == 'registration' then
            -- A source can register itself on every check.
            if checking == fiber.self() then
                return
            end
            next_check = 0
        end
        if not refresh:is_full() then
            refresh:put(true)
        end
    end

    local function checker_loop()
        fiber.name(opts.fiber_name or 'ssl_certificate.checker')
        while true do
            refresh:get(math.max(0, next_check - clock.monotonic()))
            check_noexcept()
        end
    end

    local function start_checker()
        if checker_fiber == nil or checker_fiber:status() == 'dead' then
            checker_fiber = fiber.new(checker_loop)
        end
    end

    local function apply(config_module)
        checks('table')
        config = config_module
        -- An application callback can reload the configuration. Refresh
        -- built-in sources afterwards without invoking the callback again.
        if checking == fiber.self() then
            request_check()
            return
        end
        if alerts == nil then
            alerts = opts.new_alerts(config)
        end
        start_checker()
        check_noexcept()
    end

    return {
        apply = apply,
        _check = check,
        _check_noexcept = check_noexcept,
        _discover = discover,
        request_check = request_check,
        _read_expiration = read_expiration,
        snapshot = function() return snapshot end,
        _constants = {
            check_interval = CHECK_INTERVAL,
            expiry_warning_period = EXPIRY_WARNING_PERIOD,
            alert_threshold = ALERT_THRESHOLD,
        },
    }
end

local discoveries = {}
local sources
local checker = new({
    fiber_name = 'ssl_certificate.config',
    discover = function(config, records, add_certificate, pool_only)
        local failures = {}
        -- A callback can replace itself. Keep its result and the source
        -- list from the same cycle until the next full check.
        if not pool_only then
            sources = table.copy(discoveries)
        end
        for _, source in ipairs(sources) do
            -- An application callback can open a connection. Calling it
            -- on eviction would immediately recreate the same connection.
            local paths, err = source.paths, source.err
            if not pool_only or paths == nil then
                paths = {}
                local ok, result = pcall(source.callback, config, paths,
                                         add_certificate)
                err = not ok and tostring(result) or nil
                if source.name:startswith('application:') then
                    source.paths, source.err = paths, err
                end
            end
            if err == nil then
                for path, record in pairs(paths) do
                    for component in pairs(record.components) do
                        add_certificate(records, path, component)
                    end
                end
            else
                failures[source.name] = err
            end
        end
        return failures
    end,
    new_alerts = function(config)
        return config:new_alerts_namespace('ssl_certificate')
    end,
    on_change = function(config)
        if config._status == 'startup_in_progress' or
           config._status == 'reload_in_progress' then
            return
        end
        config:_set_status_based_on_alerts()
    end,
})

-- Extensions register their certificate sources at initialization.
checker.register_discovery = function(name, discover)
    checks('string', 'function')
    for _, registered in ipairs(discoveries) do
        if registered.name == name then
            error(('SSL certificate discovery %q is already registered')
                  :format(name))
        end
    end
    table.insert(discoveries, {name = name, callback = discover})
end

-- Changes take effect on the next certificate check, including removal
-- of alerts for certificates that no remaining source discovers.
checker.unregister_discovery = function(name)
    checks('string')
    for i, registered in ipairs(discoveries) do
        if registered.name == name then
            table.remove(discoveries, i)
            return true
        end
    end
    return false
end

checker.register_discovery('iproto', function(config, records, add_certificate)
    add_certificate(records, config:get('iproto.ssl.ssl_cert'), 'iproto')
    add_certificate(records, config:get('iproto.ssl.ca_file'), 'iproto')
    if config._configdata_applied ~= nil then
        add_uris(records, box.cfg.listen, 'iproto')
    end
end)

checker.new = new
checker.add_uris = add_uris
checker.uri_paths = function(endpoint)
    -- The working directory may change before connpool's next check.
    local cert, ca = certificate_paths(uri.parse(endpoint))
    return cert and fio.abspath(cert), ca and fio.abspath(ca)
end

return checker
