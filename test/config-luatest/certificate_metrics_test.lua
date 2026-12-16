-- tags: parallel

local digest = require('digest')
local fiber = require('fiber')
local fio = require('fio')
local t = require('luatest')
local checker_module = require('internal.ssl_certificate')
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

g.before_each(function(g)
    g.dir = fio.tempdir()
end)

g.after_each(function(g)
    fio.rmtree(g.dir)
end)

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
