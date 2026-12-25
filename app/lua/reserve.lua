#!lua
-- Takes units for one customer, all or nothing, and tells Postgres through the stream.
-- Redis runs one script at a time, so nothing can change between the checks and the writes. It does
-- not roll back: every check comes before the first write.
--
-- Safe to repeat: a reservation id that is already known is returned as it is, and takes nothing.
-- Known means known to this epoch: what an earlier one remembers was not carried over by the rebuild,
-- so it holds no unit of this stock.
-- KEYS: reservation, sale, holds, customers, customer_holds, events
-- ARGV: epoch, reservation_id, customer_id, quantity, sell ('1': already paid, so sold at once)
-- Returns {outcome, ...}:
--   NEW | KNOWN, status, expires_at_ms
--   MISSING (no such sale) | ENDED | SOLD_OUT | CUSTOMER_LIMIT
local known = redis.call('HMGET', KEYS[1], 'status', 'expires_at_ms', 'epoch')
if known[1] and known[3] == ARGV[1] then
  return {'KNOWN', known[1], known[2]}
end

local sale = redis.call('HMGET', KEYS[2], 'available', 'customer_limit', 'hold_ttl_ms',
  'ends_at_ms', 'keep_until', 'sale_id', 'tenant_id')
if not sale[1] then
  return {'MISSING'}
end
local quantity = tonumber(ARGV[4])
local ends_at = tonumber(sale[4])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
if now >= ends_at then
  return {'ENDED'}
end
if tonumber(sale[1]) < quantity then
  return {'SOLD_OUT'}
end
local units = tonumber(redis.call('HGET', KEYS[4], ARGV[3]) or 0)
if units + quantity > tonumber(sale[2]) then
  return {'CUSTOMER_LIMIT'}
end

-- One clock, this one, both sets and later checks the deadline. A hold never outlives its sale.
local expires_at = string.format('%d', math.min(now + tonumber(sale[3]), ends_at))
local sell = ARGV[5] == '1'
redis.call('HSET', KEYS[1],
  'epoch', ARGV[1], 'sale_id', sale[6], 'tenant_id', sale[7], 'customer_id', ARGV[3],
  'quantity', quantity, 'expires_at_ms', expires_at, 'status', sell and 'SOLD' or 'HELD')
redis.call('EXPIREAT', KEYS[1], sale[5])
redis.call('HINCRBY', KEYS[4], ARGV[3], quantity)
redis.call('EXPIREAT', KEYS[4], sale[5])
if redis.call('HINCRBY', KEYS[2], 'available', -quantity) == 0 then
  redis.call('HSET', KEYS[2], 'sold_out', 1)
end
redis.call('HINCRBY', KEYS[2], sell and 'sold' or 'held', quantity)
if not sell then
  redis.call('ZADD', KEYS[3], expires_at, ARGV[2])
  redis.call('EXPIREAT', KEYS[3], sale[5])
  redis.call('ZADD', KEYS[5], expires_at, ARGV[2])
  redis.call('EXPIREAT', KEYS[5], sale[5])
end
for _, event in ipairs(sell and {'RESERVED', 'SOLD'} or {'RESERVED'}) do
  redis.call('XADD', KEYS[6], '*', 'type', event, 'epoch', ARGV[1], 'sale_id', sale[6],
    'tenant_id', sale[7], 'reservation_id', ARGV[2], 'customer_id', ARGV[3],
    'quantity', quantity, 'expires_at_ms', expires_at)
end
return {'NEW', sell and 'SOLD' or 'HELD', expires_at}
