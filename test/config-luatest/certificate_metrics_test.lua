-- tags: parallel

local aboard = require('internal.config.utils.aboard')
local digest = require('digest')
local fiber = require('fiber')
local fio = require('fio')
local fun = require('fun')
local t = require('luatest')
local certificates = require('certificates')
local checker_module = require('internal.ssl_certificate')
local metrics = require('metrics')
local ssl = require('metrics.tarantool.ssl')
local helpers = require('test.config-luatest.helpers')

local g = helpers.group()
local cert_dir = fio.pathjoin(debug.__dir__, '..', 'ssl_cert')
local cert = fio.pathjoin(cert_dir, 'server.crt')
local cert2 = fio.pathjoin(cert_dir, 'server2.crt')
local ca = fio.pathjoin(cert_dir, 'ca.crt')

local function read(path)
    local fh = assert(fio.open(path, {'O_RDONLY'}))
    local data = assert(fh:read())
    assert(fh:close())
    return data
end

local function write(path, data)
    local fh = assert(fio.open(path, {'O_WRONLY', 'O_CREAT', 'O_TRUNC'},
                              tonumber('600', 8)))
    assert(fh:write(data))
    assert(fh:close())
end

local function new_checker()
    local state = {paths = {}, board = aboard.new({log_f = function() end})}
    local checker = checker_module.new({
        fiber_name = 'ssl_certificate.test',
        discover = function(_, records, add)
            for _, path in ipairs(state.paths) do
                add(records, path, 'test')
            end
            if state.on_discover ~= nil then
                state.on_discover()
            end
        end,
        new_alerts = function()
            return state.board:new_namespace('test')
        end,
        log_errors = false,
    })
    return checker, state
end

g.before_each(function(g)
    g.dir = fio.tempdir()
    metrics.clear()
    ssl.set_source(nil)
end)

g.after_each(function(g)
    local f = t.tarantool.find_fiber_by_name('ssl_certificate.test')
    if f ~= nil then
        f:cancel()
    end
    certificates.unregister('certificate-metrics-test')
    ssl.set_source(nil)
    metrics.clear()
    fio.rmtree(g.dir)
end)

g.test_refresh_during_startup = function()
    local checker, state = new_checker()
    state.on_discover = function()
        state.on_discover = nil
        fiber.create(function()
            state.paths = {cert}
            checker.request_check('registration')
        end)
    end
    checker.apply({})
    t.helpers.retrying({}, function()
        t.assert(checker.snapshot().files[fio.abspath(cert)].success)
    end)
end

g.test_certificate_parser_yields = function()
    -- Exclude the yields from file I/O.
    local data = read(cert)
    local csw = fiber.self():csw()
    local inventory = assert(box.internal.ssl_cert_info_parse(data))
    t.assert_gt(fiber.self():csw(), csw)
    t.assert_equals(#inventory, 1)
end

g.test_bundle_metadata = function(g)
    local path = fio.pathjoin(g.dir, 'identity.pem')
    local header = '\n# Root CA\n=== /CN=Root CA\nCertificate:\n    Data:\n'
    write(path, read(cert) .. header .. read(ca) .. read(cert2))
    local expiration, err, inventory = checker_module._read_expiration(path)
    t.assert(expiration, err)
    t.assert_equals(#inventory, 3)
    t.assert_equals(inventory[1].cert_cn_subject, 'tarantool.io')
    t.assert_equals(inventory[1].cert_cn_issuer, '')
    t.assert_equals(inventory[2].cert_cn_subject, '')
    t.assert_equals(inventory[2].cert_cn_issuer, '')
    t.assert_equals(inventory[1].valid_until, '2121-12-04T11:58:50Z')
    t.assert_equals(inventory[1].serial_number_cert,
                    '15C6967D24F9A65CF580582F0BC698B2D48E414F')
    t.assert_equals(expiration, inventory[2].expiration)
    t.assert_lt(expiration, inventory[1].expiration)
end

local function decode_pem(pem)
    return digest.base64_decode(pem:match('^[^\n]+\n(.-)\n%-'))
end

local function encode_pem(der)
    return '-----BEGIN CERTIFICATE-----\n' .. digest.base64_encode(der) ..
           '\n-----END CERTIFICATE-----\n'
end

g.test_duplicate_metric_labels = function()
    local pem = read(cert)
    local der = decode_pem(pem)
    -- Changing the signature leaves all the metric labels intact.
    local changed = der:sub(1, -2) .. string.char((der:byte(-1) + 1) % 256)
    for _, other in ipairs({pem, encode_pem(changed)}) do
        local info, err = box.internal.ssl_cert_info_parse(pem .. other)
        t.assert_equals(info, nil)
        t.assert_str_contains(tostring(err), 'Duplicate certificate')
    end
end

g.test_short_serial_numbers = function()
    local der = decode_pem(read(cert))
    -- The fixture has two long-form sequence lengths followed by a 20-byte
    -- serial. Inventory does not verify signatures or certificate trust.
    t.assert_equals(der:sub(9, 10), string.char(2, 20))
    local function length_at(offset)
        return der:byte(offset) * 256 + der:byte(offset + 1) - 19
    end
    local function length_bytes(value)
        return string.char(math.floor(value / 256), value % 256)
    end
    local serials = {[0] = '0', [1] = '1', [15] = 'F', [0xf1] = '-F'}
    for serial, expected in pairs(serials) do
        local changed = der:sub(1, 2) .. length_bytes(length_at(3)) ..
            der:sub(5, 6) .. length_bytes(length_at(7)) ..
            string.char(2, 1, serial) .. der:sub(31)
        local pem = encode_pem(changed)
        local inventory = assert(box.internal.ssl_cert_info_parse(pem))
        t.assert_equals(inventory[1].serial_number_cert, expected)
    end
end

g.test_group_schema = function()
    local config = require('internal.config.instance_config')
    for _, filter in ipairs({'include', 'exclude'}) do
        config:validate({metrics = {[filter] = {'ssl'}}})
        local variants = config:jsonschema().properties.metrics.properties
            [filter].items.anyOf[1].enum
        t.assert_items_include(variants, {'ssl'})
    end
end

g.test_relative_paths_keep_configured_symlink_name = function(g)
    local target = fio.pathjoin(g.dir, 'target.pem')
    write(target, read(cert))
    assert(fio.symlink(target, fio.pathjoin(g.dir, 'current.pem')))
    local checker, state = new_checker()
    local cwd = fio.cwd()
    assert(fio.chdir(g.dir))
    local expected = fio.pathjoin(fio.cwd(), 'current.pem')
    state.paths = {'./current.pem', 'current.pem', 'target.pem'}
    local ok, err = pcall(checker.apply, {})
    assert(fio.chdir(cwd))
    t.assert(ok, tostring(err))
    local files = checker.snapshot().files
    t.assert_equals(fun.iter(files):length(), 2)
    t.assert(files[expected].success)
    t.assert(files[fio.pathjoin(fio.dirname(expected), 'target.pem')].success)
end

g.test_application_registration = function()
    local name = 'certificate-metrics-test'
    local paths = {cert}
    local function source() return paths end
    certificates.register(name, source)
    local records = checker_module._discover()
    t.assert(records[fio.abspath(cert)].components[name])
    for _, invalid in ipairs({{cert, ''}, 'not a path list'}) do
        paths = invalid
        local records, failures = checker_module._discover()
        t.assert(failures['application:' .. name])
        local record = records[fio.abspath(cert)]
        t.assert_not(record and record.components[name])
    end
    t.assert(certificates.unregister(name))
    t.assert_not(certificates.unregister(name))
end

g.test_reject_entire_invalid_bundle = function()
    local pem = read(cert)
    local truncated = pem:match('^(.-)\n%-+END CERTIFICATE')
    for _, data in ipairs({
        '', 'PKCS12', pem .. 'garbage',
        encode_pem(decode_pem(pem) .. '\0'),
        (pem:gsub('(\n[^\n]+)\n', '%1\0oops\n', 1)),
        pem .. 'Certificate:\n    Data:\n',
        truncated .. '\n' .. read(cert2),
        truncated .. '\n -----END CERTIFICATE-----\n' .. read(cert2),
        'Certificate:\n    Data:\n    ' .. truncated .. '\n' .. read(cert2),
        pem .. '-----BEGIN CERTIFICATE-----\nbroken\n' ..
            '-----END CERTIFICATE-----\n',
        pem .. '-----BEGIN CERTIFICATE-----\ntruncated',
        'garbage\n' .. pem,
    }) do
        local inventory, err = box.internal.ssl_cert_info_parse(data)
        t.assert_equals(inventory, nil)
        t.assert_str_contains(tostring(err), 'Error loading SSL certificate')
        t.assert_not_str_contains(tostring(err), '\n')
    end
end

g.test_rotation_failure_recovery_and_removal = function(g)
    local checker, state = new_checker()
    local path = fio.pathjoin(g.dir, 'current.pem')
    write(path, read(cert) .. read(ca))
    state.paths = {path, path}
    checker.apply({})
    local old = checker.snapshot()
    t.assert_equals(fun.iter(old.files):length(), 1)
    t.assert_equals(#old.files[path].certificates, 2)
    t.assert_ge(old.last_check, old.files[path].last_check)

    write(path, read(cert2))
    checker._check()
    t.assert(checker.snapshot().success)
    t.assert_equals(#checker.snapshot().files[path].certificates, 1)
    t.assert_equals(#old.files[path].certificates, 2)

    write(path, 'invalid')
    checker._check()
    t.assert_not(checker.snapshot().success)
    local file = checker.snapshot().files[path]
    t.assert_not(file.success)
    t.assert_equals(file.certificates, {})
    t.assert_not(state.board:is_empty())

    write(path, read(cert))
    checker._check()
    t.assert(checker.snapshot().success)
    t.assert(state.board:is_empty())
    state.paths = {}
    checker._check()
    t.assert(checker.snapshot().success)
    t.assert_equals(checker.snapshot().files, {})
end

g.test_caught_internal_failure_clears_inventory = function(g)
    local checker, state = new_checker()
    local path = fio.pathjoin(g.dir, 'missing.pem')
    state.paths = {cert, path}
    checker.apply({})
    t.assert_not_equals(checker.snapshot().files[fio.abspath(cert)], nil)
    state.paths = {cert}
    local drop = state.board.drop
    state.board.drop = function() error('injected internal failure') end
    t.assert_not(checker._check_noexcept())
    t.assert_equals(checker.snapshot().files, {})
    t.assert_not(checker.snapshot().success)
    state.board.drop = drop
    t.assert(checker._check_noexcept())
    t.assert(checker.snapshot().success)
end

g.test_atomic_publication_and_cached_non_yielding_collection = function()
    local checker, state = new_checker()
    state.paths = {cert}
    checker.apply({})
    local old = checker.snapshot()
    ssl.set_source(checker.snapshot, 'i-001')
    metrics.cfg({include = {'ssl'}})
    local started = fiber.channel(1)
    local release = fiber.channel(1)
    state.paths = {cert, ca}
    state.on_discover = function()
        started:put(true)
        release:get()
    end
    local checking = fiber.new(checker._check)
    checking:set_joinable(true)
    t.assert(started:get(5))
    local open = fio.open
    fio.open = function() error('scrape attempted file IO') end
    local csw = fiber.self():csw()
    local ok, result = pcall(metrics.collect, {invoke_callbacks = true})
    local after = fiber.self():csw()
    fio.open = open
    release:put(true)
    local joined, err = checking:join()
    t.assert(joined, tostring(err))
    t.assert(ok, tostring(result))
    t.assert_equals(after, csw)
    -- Two checker gauges, two file gauges and one expiration gauge.
    t.assert_equals(#result, 5)
    t.assert_not_equals(checker.snapshot(), old)
    t.assert_equals(#metrics.collect({invoke_callbacks = true}), 8)
end

local function configured(cconfig, config, previous_cert)
    local cluster_config = require('internal.config.cluster_config')
    local configdata = require('internal.config.configdata')
    cluster_config:validate(cconfig)
    local iconfig = cluster_config:instantiate(cconfig, 'i-001')
    if config == nil then
        config = {_instance_name = 'i-001', _aboard = aboard.new()}
        setmetatable(config, getmetatable(require('config')))
        function config:_set_status_based_on_alerts() end
    end
    -- Let the appliers resolve peers without opening connections.
    local saved_box_cfg = box.cfg
    local loaded, vshard = package.loaded.vshard, _G.vshard
    box.cfg = function(cfg) box.cfg = cfg end
    package.loaded.vshard = {
        consts = {VERSION = '0.1.41'},
        router = {cfg = function() end},
    }
    local ok, records, failures = pcall(function()
        config._configdata = configdata.new(iconfig, cconfig, 'i-001')
        require('internal.config.applier.box_cfg').apply(config)
        require('internal.config.applier.sharding').stage_2.apply(config)
        function config._configdata:sharding()
            error('Certificate discovery rebuilt the sharding configuration')
        end
        if previous_cert ~= nil then
            -- A later applier can still fail before publication.
            local previous = checker_module._discover()
            t.assert(previous[previous_cert].components.sharding)
        end
        config._configdata_applied = config._configdata
        checker_module.apply(config)
        return checker_module._discover()
    end)
    box.cfg = saved_box_cfg
    package.loaded.vshard, _G.vshard = loaded, vshard
    local health = require('internal.healthcheck')
    health.remove_health_check('vshard.router', {if_exists = true})
    t.assert(ok, tostring(records))
    t.assert_equals(failures, {})
    return records, config
end

g.test_replication_and_sharding_inventory = function(g)
    local function fixture(name)
        local path = fio.pathjoin(g.dir, name .. '.pem')
        write(path, read(cert2))
        return path
    end
    local peer_ca = fixture('peer-ca')
    local storage_cert = fixture('storage')
    local storage_ca = fixture('storage-ca')
    local ignored = fixture('remote-global')
    local cconfig = {
        iproto = {ssl = {ssl_cert = cert, ca_file = ca}},
        groups = {g = {replicasets = {
            r1 = {sharding = {roles = {'router'}}, instances = {
                ['i-001'] = {
                    database = {mode = 'rw'},
                    iproto = {listen = {{uri = 'localhost:3301'}}},
                },
                ['i-002'] = {iproto = {advertise = {peer = {
                    uri = 'localhost:3302', params = {
                        transport = 'ssl', ssl_cert_file = cert2,
                        ssl_ca_file = peer_ca,
                    },
                }}}},
                ['i-003'] = {iproto = {listen = {{
                    uri = 'localhost:3303', params = {transport = 'ssl'},
                }}}},
            }},
            r2 = {sharding = {roles = {'storage'}}, instances = {storage = {
                iproto = {
                    ssl = {ssl_cert = ignored, ca_file = ignored},
                    advertise = {
                        peer = {uri = 'localhost:3304'},
                        sharding = {uri = 'localhost:3304', params = {
                            transport = 'ssl', ssl_cert_file = storage_cert,
                            ssl_ca_file = storage_ca,
                        }},
                    },
                },
            }}},
        }}},
    }
    local records, config = configured(cconfig)
    t.assert(records[fio.abspath(cert)].components.iproto)
    t.assert(records[fio.abspath(ca)].components.iproto)
    t.assert(records[fio.abspath(cert)].components.replication)
    t.assert(records[fio.abspath(ca)].components.replication)
    t.assert(records[fio.abspath(cert2)].components.replication)
    t.assert(records[peer_ca].components.replication)
    t.assert(records[storage_cert].components.sharding)
    t.assert(records[storage_ca].components.sharding)
    t.assert_equals(records[ignored], nil)
    t.assert(checker_module.snapshot().success)

    local replicasets = cconfig.groups.g.replicasets
    local advertise = replicasets.r2.instances.storage.iproto.advertise
    local new_cert = fixture('storage-new')
    advertise.sharding.params.ssl_cert_file = new_cert
    records = configured(cconfig, config, storage_cert)
    t.assert_equals(records[storage_cert], nil)
    t.assert(records[new_cert].components.sharding)

    replicasets.r1.instances['i-002'] = nil
    replicasets.r1.sharding = nil
    records = configured(cconfig, config, new_cert)
    for _, path in ipairs({cert2, peer_ca, new_cert, storage_ca}) do
        t.assert_equals(records[fio.abspath(path)], nil)
        t.assert_equals(checker_module.snapshot().files[fio.abspath(path)], nil)
    end
    t.assert(records[fio.abspath(cert)].components.replication)
    t.assert(records[fio.abspath(ca)].components.replication)

    cconfig.replication = {peers = {}}
    records = configured(cconfig, config)
    t.assert_equals(records[fio.abspath(cert)].components.replication, nil)
    t.assert_equals(records[fio.abspath(ca)].components.replication, nil)
end

g.test_connpool_certificates = function(g)
    local dir = fio.abspath(cert_dir)
    local missing = fio.pathjoin(g.dir, 'missing.crt')
    local client = fio.pathjoin(g.dir, 'client.crt')
    assert(fio.copyfile(fio.pathjoin(dir, 'client.crt'), client))
    local function peer(socket, params)
        return {iproto = {advertise = {peer = {uri = socket, params = params}}}}
    end
    local socket = 'unix/:./ssl.iproto'
    helpers.success_case(g, {
        options = {
            ['connpool.idle_timeout'] = 1,
            ['config.context.broken'] =
                'ssl.iproto?transport=ssl&ssl_ca_file=' .. missing,
            ['iproto.listen'] = {
                {uri = 'unix/:./instance-001.iproto'},
                {uri = socket, params = {
                    transport = 'ssl', ssl_cert_file = fio.abspath(cert),
                    ssl_key_file = fio.pathjoin(dir, 'server.key'),
                }},
            },
            ['groups.group-001.replicasets.r2.instances'] = {
                online = peer(socket, {
                    transport = 'ssl', ssl_ca_file = fio.abspath(ca),
                }),
                offline = peer('unix/:./absent.iproto', {
                    transport = 'ssl', ssl_cert_file = client,
                    ssl_key_file = fio.pathjoin(dir, 'client.key'),
                }),
                broken = peer('unix/:./{{ context.broken }}'),
                retry = peer(socket, {
                    transport = 'ssl', ssl_ca_file = 'retry.crt',
                }),
            },
        },
        verify_args = {fio.abspath(ca), client, missing, fio.abspath(cert2)},
        verify = function(ca, client, missing, web_cert)
            local pool = require('experimental.connpool')
            local checker = require('internal.ssl_certificate')
            local function files()
                return checker.snapshot().files
            end
            t.assert_equals(files()[ca], nil)
            t.assert_equals(files()[client], nil)
            t.assert_equals(files()[missing], nil)
            -- The pool has already been scanned when this source runs.
            local certificates = require('certificates')
            local calls, ok, err = 0
            local function web()
                calls = calls + 1
                certificates.register('web', web)
                ok, err = pcall(pool.connect, 'broken')
                return {web_cert}
            end
            certificates.register('web', web)
            t.helpers.retrying({}, function()
                t.assert_not(files()[missing].success)
                t.assert(files()[web_cert].success)
            end)
            t.assert_not(ok)
            t.assert_str_contains(err, 'Unable to connect')
            local fio = require('fio')
            local retry = fio.abspath('retry.crt')
            t.assert_error_msg_contains('Unable to connect', pool.connect,
                                        'retry')
            t.assert_items_equals(pool.filter({instances = {
                'online', 'offline',
            }}), {'online'})
            t.helpers.retrying({}, function()
                t.assert(files()[ca].success)
                t.assert(files()[client].success)
                t.assert_not(files()[missing].success)
                t.assert_not(files()[retry].success)
            end)
            -- A retry with the same path must refresh the failed check.
            assert(fio.copyfile(ca, retry))
            local conn = pool.connect('retry')
            t.assert(conn:ping())
            t.helpers.retrying({}, function()
                t.assert(files()[retry].success)
            end)
            -- Expire both cached connections and the failed attempt.
            t.helpers.retrying({}, function()
                t.assert_equals(files()[ca], nil)
                t.assert_equals(files()[client], nil)
                t.assert_equals(files()[missing], nil)
                -- Explicit connect() pins this connection in the cache.
                t.assert(files()[retry].success)
                t.assert(checker.snapshot().success)
            end)
            t.assert(files()[web_cert].success)
            t.assert_equals(calls, 1)

            -- The CA may be restored before the pool tries to reconnect.
            assert(fio.unlink(retry))
            certificates.unregister('web')
            t.helpers.retrying({}, function()
                t.assert_equals(files()[web_cert], nil)
                t.assert_not(files()[retry].success)
            end)
            assert(fio.copyfile(ca, retry))
            conn:close()
            conn = pool.connect('retry')
            t.helpers.retrying({}, function()
                t.assert(files()[retry].success)
            end)

            -- A synchronous error must not stop the reconnect watchdog.
            assert(fio.unlink(retry))
            conn:close()
            t.helpers.retrying({timeout = 8}, function()
                t.assert_not(files()[retry].success)
            end)

            -- Start another failed attempt while the idle watchdog
            -- is closing its last unpinned connection.
            local netbox = require('net.box')
            local connect = netbox.connect
            netbox.connect = function(...)
                local c = connect(...)
                c:on_disconnect(function() pcall(pool.connect, 'broken') end)
                return c
            end
            t.assert_equals(pool.filter({instances = {'online'}}), {'online'})
            netbox.connect = connect
            t.helpers.retrying({}, function()
                t.assert_not(files()[missing].success)
            end)
            -- The pinned connection must outlive the idle timeout
            -- even between failed reconnect attempts.
            t.assert_not(files()[retry].success)
            t.helpers.retrying({}, function()
                t.assert_equals(files()[missing], nil)
            end)
            assert(fio.copyfile(ca, retry))
            t.helpers.retrying({timeout = 8}, function()
                t.assert(files()[retry].success)
            end)

            -- The certificate can recover while the peer remains offline.
            local function connect_offline()
                t.assert_error_msg_contains('Unable to connect', pool.connect,
                                            'offline')
                t.helpers.retrying({}, function()
                    t.assert(files()[client].success)
                end)
            end
            connect_offline()
            assert(fio.rename(client, client .. '.bak'))
            checker._check()
            t.assert_not(files()[client].success)
            assert(fio.rename(client .. '.bak', client))
            connect_offline()
            t.assert(checker._discover()[client].components.connpool)
        end,
    })
end

g.test_real_explicit_replication_inventory = function()
    local records = configured({
        iproto = {ssl = {ssl_cert = cert, ca_file = ca}},
        replication = {peers = {
            'localhost:3302?transport=ssl&ssl_cert_file=' .. cert2 ..
                '&ssl_ca_file=' .. ca,
            'localhost:3303?ssl_cert_file=' .. cert,
        }},
        groups = {g = {replicasets = {
            r1 = {instances = {['i-001'] = {}}},
        }}},
    })
    t.assert(records[fio.abspath(cert2)].components.replication)
    t.assert(records[fio.abspath(ca)].components.replication)
    t.assert_equals(records[fio.abspath(cert)].components.replication, nil)

    -- box.cfg() also accepts a single URI record or a comma-separated list.
    local saved_box_cfg = box.cfg
    box.cfg = {
        listen = {uri = 'localhost:3301', params = {
            transport = 'ssl', ssl_cert_file = cert2,
        }},
        replication = 'localhost:3302,localhost:3303?transport=ssl' ..
                      '&ssl_ca_file=' .. ca,
    }
    local records, failures = checker_module._discover()
    box.cfg = saved_box_cfg
    t.assert_equals(failures, {})
    t.assert(records[fio.abspath(cert2)].components.iproto)
    t.assert(records[fio.abspath(ca)].components.replication)
end

g.test_app_file_registration = function(g)
    local function script(path)
        return ([[
            require('certificates').register('web', function()
                return {%q}
            end)
        ]]):format(fio.abspath(path))
    end
    local function verify(path)
        local metrics = require('metrics')
        t.helpers.retrying({}, function()
            local files = {}
            for _, m in ipairs(metrics.collect({invoke_callbacks = true})) do
                if m.metric_name == 'certificate_time_to_expire' then
                    table.insert(files, m.label_pairs.cert_file)
                end
            end
            t.assert_equals(files, {path})
        end)
    end
    helpers.reload_success_case(g, {
        options = {['app.file'] = 'main.lua', ['metrics.include'] = {'ssl'}},
        script = script(cert),
        verify = verify,
        verify_args = {fio.basename(cert)},
        script_2 = script(ca),
        verify_2 = verify,
        verify_args_2 = {fio.basename(ca)},
    })
end
