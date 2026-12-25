#!lua flags=allow-oom
-- The only way a hold ends: SOLD, RELEASED or EXPIRED. The first script to run wins, because a hold
-- that is no longer HELD is left alone. SOLD and RELEASED need a live hold, EXPIRED an overdue one,
-- by the same clock, so payment and expiry can never both be allowed.
--
-- allow-oom: a full Redis must still be able to take payments and give units back.
-- KEYS: reservation, sale, holds, customers, customer_holds, events
-- ARGV: reservation_id, new status, epoch
-- Returns {changed (1 or 0), status now}; {0} if this epoch does not know the reservation or its sale.
local hold = redis.call('HMGET', KEYS[1], 'status', 'expires_at_ms', 'quantity', 'customer_id',
  'epoch', 'sale_id', 'tenant_id')
if not hold[1] or hold[5] ~= ARGV[3] then
  return {0}
end
if hold[1] ~= 'HELD' then
  return {0, hold[1]}
end
if redis.call('EXISTS', KEYS[2]) == 0 then
  return {0}
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local overdue = tonumber(hold[2]) <= now
if overdue ~= (ARGV[2] == 'EXPIRED') then
  return {0, 'HELD'}
end

local quantity = tonumber(hold[3])
redis.call('HSET', KEYS[1], 'status', ARGV[2])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[5], ARGV[1])
redis.call('HINCRBY', KEYS[2], 'held', -quantity)
if ARGV[2] == 'SOLD' then
  redis.call('HINCRBY', KEYS[2], 'sold', quantity)
else
  redis.call('HINCRBY', KEYS[2], 'available', quantity)
  redis.call('HSET', KEYS[2], 'sold_out', 0)
  if redis.call('HINCRBY', KEYS[4], hold[4], -quantity) == 0 then
    redis.call('HDEL', KEYS[4], hold[4])
  end
end
redis.call('XADD', KEYS[6], '*', 'type', ARGV[2], 'epoch', hold[5], 'sale_id', hold[6],
  'tenant_id', hold[7], 'reservation_id', ARGV[1], 'customer_id', hold[4],
  'quantity', quantity, 'expires_at_ms', hold[2])
return {1, ARGV[2]}
