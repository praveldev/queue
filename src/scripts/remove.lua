-- script: remove
-- ARGV: id. Returns 0 when there is no such job, or it is running.
local job = K .. 'job:' .. ARGV[1]
local state = redis.call('HGET', job, 'state')
if not state or state == 'active' then return 0 end
for _, set in ipairs({'wait', 'delayed', 'failed'}) do redis.call('ZREM', K .. set, ARGV[1]) end
redis.call('DEL', job)
return 1
