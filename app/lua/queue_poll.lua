#!lua flags=no-writes
-- Where one buyer stands. Writes nothing, so thousands of polls cost no disk.
-- KEYS: queue, waiting, admitted   ARGV: customer_id
-- Returns {now_ms, state, resume_at_ms, people ahead or -1, admitted_until_ms or 0}
local time = redis.call('TIME')
local queue = redis.call('HMGET', KEYS[1], 'state', 'resume_at')
return {
  tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000),
  queue[1] or 'OPEN',
  tonumber(queue[2] or 0),
  redis.call('ZRANK', KEYS[2], ARGV[1]) or -1,
  tonumber(redis.call('HGET', KEYS[3], ARGV[1]) or 0),
}
