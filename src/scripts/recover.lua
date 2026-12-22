-- script: recover
-- ARGV: how often a job may lose its worker. Returns id and 1 (failed) or 0 (waits again) for up to 100 lapsed jobs.
local out = {}
for _, id in ipairs(redis.call('ZRANGEBYSCORE', K .. 'active', '-inf', int(now), 'LIMIT', '0', '100')) do
  local job = K .. 'job:' .. id
  redis.call('ZREM', K .. 'active', id)
  if redis.call('EXISTS', job) == 1 then
    redis.call('HDEL', job, 'token')
    local stalled = redis.call('HINCRBY', job, 'stalled', '1')
    local failed = stalled > tonumber(ARGV[1])
    if failed then
      fail(id, 'the worker stopped responding ' .. int(stalled) .. (stalled == 1 and ' time' or ' times'))
    else
      enqueue(id)
    end
    out[#out + 1] = {id, failed and 1 or 0}
  end
end
return out
