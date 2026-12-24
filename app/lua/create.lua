#!lua
-- Puts a sale's full stock into Redis. Never overwrites: 0 if the sale is already here.
-- KEYS: sale, epochs
-- ARGV: epoch, sale_id, tenant_id, units, customer_limit, hold_ttl_ms, ends_at_ms, keep_until (s)
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('HSET', KEYS[1],
  'sale_id', ARGV[2], 'tenant_id', ARGV[3],
  'available', ARGV[4], 'held', 0, 'sold', 0, 'sold_out', 0,
  'customer_limit', ARGV[5], 'hold_ttl_ms', ARGV[6], 'ends_at_ms', ARGV[7], 'keep_until', ARGV[8])
redis.call('EXPIREAT', KEYS[1], ARGV[8])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
return 1
