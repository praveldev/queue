-- script: failed
-- ARGV: how many, at least 1. Returns id, data, error, attempts made and time of each failed job, the latest first.
local out = {}
local found = redis.call('ZREVRANGE', K .. 'failed', '0', int(ARGV[1] - 1), 'WITHSCORES')
for i = 1, #found, 2 do
  local f = redis.call('HMGET', K .. 'job:' .. found[i], 'data', 'error', 'made')
  if f[1] then out[#out + 1] = {found[i], f[1], f[2] or '', f[3], int(tonumber(found[i + 1]))} end
end
return out
