#!lua
-- A token bucket: it holds one second's worth and refills all the time. Every call takes a token.
-- KEYS: bucket   ARGV: rate (per second)
-- Returns 0 if the call may go ahead, otherwise the milliseconds until the next token.
local rate = tonumber(ARGV[1])
local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000
local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = rate
if bucket[1] then
  -- Never a step back, should the clock be corrected.
  local passed = math.max(0, now - tonumber(bucket[2]))
  tokens = math.min(rate, tonumber(bucket[1]) + passed * rate)
end
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', string.format('%.6f', tokens), 'at', string.format('%.6f', now))
-- Full again after a second, and a missing bucket counts as full.
redis.call('PEXPIRE', KEYS[1], 2000)
return wait
