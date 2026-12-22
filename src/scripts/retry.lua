-- script: retry
-- ARGV: id. Returns 0 when there is no such failed job.
local job = K .. 'job:' .. ARGV[1]
if redis.call('HGET', job, 'state') ~= 'failed' then return 0 end
redis.call('ZREM', K .. 'failed', ARGV[1])
redis.call('HSET', job, 'made', '0', 'stalled', '0')
redis.call('HDEL', job, 'error')
enqueue(ARGV[1])
return 1
