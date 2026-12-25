#!lua
-- One round of admission for one sale: whoever is due moves from the queue to the admitted.
-- All or nothing, by this clock only. A second admitter finds that nobody is due yet.
-- KEYS: queue, waiting, admitted
-- ARGV: rate (per second), available (-1: unknown), held, valid_ms, starts_at_ms, ends_at_ms,
--       keep_until (s), pause_ms
-- Returns how many were admitted
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local starts_at, ends_at = tonumber(ARGV[5]), tonumber(ARGV[6])
if now < starts_at or now >= ends_at then
  return 0
end
local rate, available, held = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
if redis.call('EXISTS', KEYS[1]) == 0 then
  -- Redis has lost the queue: those with early places must have the time to bring them back.
  redis.call('HSET', KEYS[1], 'resume_at', now + tonumber(ARGV[8]))
  redis.call('EXPIREAT', KEYS[1], ARGV[7])
end

local state = 'OPEN'
if available == 0 and held == 0 then
  state = 'SOLD_OUT'
elseif available <= 0 then
  state = 'PAUSED'
end
local queue = redis.call('HMGET', KEYS[1], 'resume_at', 'round_at', 'credit')
local resume_at = tonumber(queue[1] or 0)
if now < resume_at then
  redis.call('HSET', KEYS[1], 'state', state)
  return 0
end
-- Whole people are admitted, so what is left of the last one counts for the next round. Never more
-- than one second's worth: time without an admitter must not end in a wave.
local since = math.max(tonumber(queue[2] or 0), starts_at, resume_at)
local credit = math.min(rate, tonumber(queue[3] or 0) + math.max(0, now - since) * rate / 1000)
local due = math.min(math.floor(credit), math.max(0, available))
local admitted = 0
if due > 0 then
  local next_ones = redis.call('ZPOPMIN', KEYS[2], due)
  local valid_until = string.format('%d', math.min(now + tonumber(ARGV[4]), ends_at))
  for i = 1, #next_ones, 2 do
    redis.call('HSET', KEYS[3], next_ones[i], valid_until)
    admitted = admitted + 1
  end
  if admitted > 0 then
    redis.call('EXPIREAT', KEYS[3], ARGV[7])
  end
end
redis.call('HSET', KEYS[1], 'state', state, 'round_at', string.format('%d', now),
  'credit', string.format('%.6f', credit - admitted))
return admitted
