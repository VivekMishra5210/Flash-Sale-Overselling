#!lua flags=allow-oom
-- Drops stream entries that Postgres has, and only those: everything before the oldest entry that is
-- not acknowledged, or, if all are, before the last one delivered. Computed here and not by the
-- caller, so that even a caller with an outdated view cannot drop too much.
-- KEYS: events   ARGV: group   Returns how many entries were dropped.
local pending = redis.call('XPENDING', KEYS[1], ARGV[1])
local first_needed = pending[2]
if not first_needed then
  for _, group in ipairs(redis.call('XINFO', 'GROUPS', KEYS[1])) do
    local fields = {}
    for i = 1, #group, 2 do
      fields[group[i]] = group[i + 1]
    end
    if fields['name'] == ARGV[1] then
      first_needed = fields['last-delivered-id']
    end
  end
end
if not first_needed then
  return 0
end
return redis.call('XTRIM', KEYS[1], 'MINID', first_needed)
