#!lua flags=no-writes
-- The counters of a sale and the last id of the stream, at one moment. Read separately, an event in
-- between would look like drift.
-- KEYS: sale, events   Returns {last id, available, held, sold}; only {last id} without the sale.
local last = '0-0'
if redis.call('EXISTS', KEYS[2]) == 1 then
  local info = redis.call('XINFO', 'STREAM', KEYS[2])
  for i = 1, #info, 2 do
    if info[i] == 'last-generated-id' then
      last = info[i + 1]
    end
  end
end
local counters = redis.call('HMGET', KEYS[1], 'available', 'held', 'sold')
if not counters[1] then
  return {last}
end
return {last, counters[1], counters[2], counters[3]}
