#!lua
-- Gives a buyer a place in the queue, or finds the one they have.
-- Before the start the place comes from the caller (keyed hash), afterwards it is the time of
-- arrival, in microseconds. So whoever came before the start is always ahead.
-- KEYS: queue, waiting, admitted
-- ARGV: customer_id, early_place, starts_at_ms, ends_at_ms, keep_until (s), max_waiting, pause_ms,
--       place on the ticket ('' when joining)
-- Returns {outcome, ...}: ENDED | SOLD_OUT | FULL | EXPIRED (only with a ticket)
--   ADMITTED, now_us | WAITING, place
local time = redis.call('TIME')
local now_us = tonumber(time[1]) * 1000000 + tonumber(time[2])
local now_ms = math.floor(now_us / 1000)
if now_ms >= tonumber(ARGV[4]) then
  return {'ENDED'}
end
if redis.call('HGET', KEYS[1], 'state') == 'SOLD_OUT' then
  return {'SOLD_OUT'}
end
local admitted_until = redis.call('HGET', KEYS[3], ARGV[1])
if admitted_until and tonumber(admitted_until) > now_ms then
  return {'ADMITTED', string.format('%d', now_us)}
end
local place = redis.call('ZSCORE', KEYS[2], ARGV[1])
if place then
  return {'WAITING', place}
end
local returning = ARGV[8] ~= ''
if returning and admitted_until then
  return {'EXPIRED'}  -- they had their turn; the ticket is used up
end
-- Not for a buyer who only comes back: that place was given already.
if not returning and redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[6]) then
  return {'FULL'}
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  -- Redis has lost the queue. Everybody gets time to come back before anybody is admitted.
  redis.call('HSET', KEYS[1], 'resume_at', now_ms + tonumber(ARGV[7]))
  redis.call('EXPIREAT', KEYS[1], ARGV[5])
end
if returning then
  place = ARGV[8]
elseif now_ms < tonumber(ARGV[3]) then
  place = ARGV[2]
else
  place = string.format('%d', now_us)
end
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZADD', KEYS[2], place, ARGV[1])
redis.call('EXPIREAT', KEYS[2], ARGV[5])
return {'WAITING', place}
