-- KEYS[1]: {tenant_id}:budget
-- KEYS[2]: {tenant_id}:res:{request_id}
-- ARGV[1]: tenant_id
-- ARGV[2]: rpm_limit
-- ARGV[3]: tpm_limit
-- ARGV[4]: budget_microusd
-- ARGV[5]: reserved_tokens
-- ARGV[6]: reserved_cost_microusd
-- ARGV[7]: res_ttl_seconds

local tenant = ARGV[1]
local rpm_limit = tonumber(ARGV[2])
local tpm_limit = tonumber(ARGV[3])
local budget_limit = tonumber(ARGV[4])
local res_tokens = tonumber(ARGV[5])
local res_cost = tonumber(ARGV[6])
local res_ttl = tonumber(ARGV[7])

local t = redis.call('TIME')
local now = tonumber(t[1])

local rpm_sum = 0
local tpm_sum = 0
local oldest_rpm_sec = nil
local oldest_tpm_sec = nil

local rpm_keys = {}
local tpm_keys = {}
local idx = 1
-- Sum 1-second buckets from now - 60 onward (61 buckets: slightly over 60s, errs toward rejecting)
for s = now - 60, now do
    rpm_keys[idx] = '{' .. tenant .. '}:rpm:' .. s
    tpm_keys[idx] = '{' .. tenant .. '}:tpm:' .. s
    idx = idx + 1
end

local rpm_vals = redis.call('MGET', unpack(rpm_keys))
local tpm_vals = redis.call('MGET', unpack(tpm_keys))

for i = 1, #rpm_vals do
    local r = tonumber(rpm_vals[i] or '0')
    if r > 0 then
        rpm_sum = rpm_sum + r
        if oldest_rpm_sec == nil then
            oldest_rpm_sec = (now - 60) + (i - 1)
        end
    end
    local tp = tonumber(tpm_vals[i] or '0')
    if tp > 0 then
        tpm_sum = tpm_sum + tp
        if oldest_tpm_sec == nil then
            oldest_tpm_sec = (now - 60) + (i - 1)
        end
    end
end

if rpm_sum + 1 > rpm_limit then
    local retry = 1
    if oldest_rpm_sec ~= nil then
        retry = math.max(1, (oldest_rpm_sec + 61) - now)
    end
    return {0, 'rpm', retry}
end

if tpm_sum + res_tokens > tpm_limit then
    local retry = 1
    if oldest_tpm_sec ~= nil then
        retry = math.max(1, (oldest_tpm_sec + 61) - now)
    end
    return {0, 'tpm', retry}
end

local spent = tonumber(redis.call('GET', KEYS[1]) or '0')
if spent + res_cost > budget_limit then
    return {0, 'budget', 0}
end

local rpm_key = '{' .. tenant .. '}:rpm:' .. now
local tpm_key = '{' .. tenant .. '}:tpm:' .. now

redis.call('INCRBY', rpm_key, 1)
redis.call('EXPIRE', rpm_key, 70)

redis.call('INCRBY', tpm_key, res_tokens)
redis.call('EXPIRE', tpm_key, 70)

redis.call('INCRBY', KEYS[1], res_cost)

redis.call('HSET', KEYS[2], 'sec', now, 'tokens', res_tokens, 'cost', res_cost)
redis.call('EXPIRE', KEYS[2], res_ttl)

return {1, 'ok', 0}
