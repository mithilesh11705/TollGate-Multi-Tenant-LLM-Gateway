-- KEYS[1]: {tenant_id}:budget
-- KEYS[2]: {tenant_id}:res:{request_id}
-- KEYS[3]: {tenant_id}:settled:{request_id}
-- ARGV[1]: tenant_id
-- ARGV[2]: actual_tokens
-- ARGV[3]: actual_cost_microusd
-- ARGV[4]: settled_ttl_seconds

if redis.call('EXISTS', KEYS[3]) == 1 then
    return {0, 'already_settled'}
end

local tenant = ARGV[1]
local actual_tokens = tonumber(ARGV[2])
local actual_cost = tonumber(ARGV[3])
local settled_ttl = tonumber(ARGV[4])

local res_data = redis.call('HMGET', KEYS[2], 'sec', 'tokens', 'cost')
local sec = res_data[1]
local res_tokens = tonumber(res_data[2])
local res_cost = tonumber(res_data[3])

if sec ~= false and res_tokens ~= nil and res_cost ~= nil then
    local cost_delta = actual_cost - res_cost
    if cost_delta ~= 0 then
        redis.call('INCRBY', KEYS[1], cost_delta)
    end

    local tpm_key = '{' .. tenant .. '}:tpm:' .. sec
    local current_bucket = tonumber(redis.call('GET', tpm_key) or '0')
    if current_bucket > 0 then
        local token_delta = actual_tokens - res_tokens
        local new_val = math.max(0, current_bucket + token_delta)
        redis.call('SET', tpm_key, new_val, 'KEEPTTL')
    end

    redis.call('DEL', KEYS[2])
end

redis.call('SET', KEYS[3], '1', 'EX', settled_ttl)
return {1, 'settled'}
