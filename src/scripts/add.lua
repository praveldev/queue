-- script: add
-- ARGV: id, caller, data, attempts, backoff, priority, delay, keep. Returns whether the job is new, and the workers.
-- `caller` is new for each call of `add`. It is kept beside the job, which may be done or removed before the second try,
-- for a minute: longer than both tries take together.
local id = ARGV[1]
local job = K .. 'job:' .. id
local workers = redis.call('ZCOUNT', K .. 'workers', '(' .. int(now), '+inf')
local call = K .. 'call:' .. ARGV[2]
if redis.call('EXISTS', call) == 1 then return {1, workers} end
if redis.call('EXISTS', job) == 1 then return {0, workers} end
local score = ARGV[6] * 2 ^ 45 + redis.call('INCR', K .. 'seq')
redis.call('SET', call, '1', 'PX', '60000')
redis.call('HSET', job, 'data', ARGV[3], 'attempts', ARGV[4], 'backoff', ARGV[5],
  'score', int(score), 'keep', ARGV[8], 'made', '0', 'stalled', '0', 'created', int(now), 'state', 'delayed')
local delay = tonumber(ARGV[7])
if delay > 0 then
  redis.call('ZADD', K .. 'delayed', int(now + delay), id)
  -- An idle worker must learn when the job is due.
  wake()
else
  enqueue(id)
end
return {1, workers}
