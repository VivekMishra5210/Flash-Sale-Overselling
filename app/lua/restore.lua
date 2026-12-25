#!lua
-- Writes one reservation of a rebuilt stock. The counters are created last, by create.lua; until
-- then every script finds no sale and refuses.
--
-- Refuses if the reservation belongs to another epoch whose stock exists: then a later rebuild is
-- finished already, and the caller is a reconciler that was replaced without noticing.
-- KEYS: reservation, holds, customer_holds
-- ARGV: epoch, reservation_id, sale_id, tenant_id, customer_id, quantity, expires_at_ms, status,
--       keep_until (s)
-- Returns 1, or 0 if refused.
local owner = redis.call('HGET', KEYS[1], 'epoch')
if owner and owner ~= ARGV[1] and redis.call('EXISTS', 'fg:' .. owner .. ':sale') == 1 then
  return 0
end
redis.call('HSET', KEYS[1],
  'epoch', ARGV[1], 'sale_id', ARGV[3], 'tenant_id', ARGV[4], 'customer_id', ARGV[5],
  'quantity', ARGV[6], 'expires_at_ms', ARGV[7], 'status', ARGV[8])
redis.call('EXPIREAT', KEYS[1], ARGV[9])
if ARGV[8] == 'HELD' then
  redis.call('ZADD', KEYS[2], ARGV[7], ARGV[2])
  redis.call('EXPIREAT', KEYS[2], ARGV[9])
  redis.call('ZADD', KEYS[3], ARGV[7], ARGV[2])
  redis.call('EXPIREAT', KEYS[3], ARGV[9])
end
return 1
