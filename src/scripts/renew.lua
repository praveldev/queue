-- script: renew
-- ARGV: worker, its sign of life, the lock, then id and token of each job. Returns 1 for each that still has its token.
alive(ARGV[1], ARGV[2])
local out = {}
for i = 4, #ARGV, 2 do
  local kept = 0
  if redis.call('HGET', K .. 'job:' .. ARGV[i], 'token') == ARGV[i + 1] then
    redis.call('ZADD', K .. 'active', int(now + ARGV[3]), ARGV[i])
    kept = 1
  end
  out[#out + 1] = kept
end
return out
