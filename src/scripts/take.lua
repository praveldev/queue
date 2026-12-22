-- script: take
-- ARGV: worker, its sign of life, the lock, the most bytes of payload, the number of the call, how many attempts end, five
-- arguments of `finish` for each of them, then a token for each job wanted. Returns two lists: what `finish` returned for each end; and the
-- milliseconds until the next delayed job, 0 when jobs still wait, -1 without either, and then for each job: id, data,
-- attempts, attempts made, backoff, created, token.
local ended = {}
for n = 1, tonumber(ARGV[6]) do ended[n] = finish(2 + 5 * n) end
-- The place before the first token.
local base = 6 + 5 * #ended
alive(ARGV[1], ARGV[2])
local due = redis.call('ZRANGEBYSCORE', K .. 'delayed', '-inf', int(now), 'LIMIT', '0', '1000')
for _, id in ipairs(due) do
  redis.call('ZREM', K .. 'delayed', id)
  if redis.call('EXISTS', K .. 'job:' .. id) == 1 then enqueue(id) end
end
local wanted = #ARGV - base
local out = {-1}

-- Gives a job to the caller.
local function give(id, token)
  local job = K .. 'job:' .. id
  local f = redis.call('HMGET', job, 'data', 'attempts', 'made', 'backoff', 'created')
  redis.call('ZADD', K .. 'active', int(now + ARGV[3]), id)
  redis.call('HSET', job, 'state', 'active', 'token', token)
  out[#out + 1] = {id, f[1], f[2], f[3], f[4], f[5], token}
end

-- What this worker took last: the number of that call, then the ids in the order of the tokens. The same number again
-- means that the answer was lost, so the jobs that still have their tokens are given once more, and no others. A lower
-- one is a call that was given up and comes late: nobody would run its jobs.
local took = K .. 'took:' .. ARGV[1]
local last = {}
for word in string.gmatch(redis.call('GET', took) or '', '%S+') do last[#last + 1] = word end
local call, latest = tonumber(ARGV[5]), tonumber(last[1] or 0)
if call == latest then
  for i = 2, #last do
    local token = ARGV[base + i - 1]
    if redis.call('HGET', K .. 'job:' .. last[i], 'token') == token then give(last[i], token) end
  end
elseif call > latest then
  last = {ARGV[5]}
  local bytes = 0
  for _, id in ipairs(redis.call('ZRANGE', K .. 'wait', '0', int(wanted - 1))) do
    local size = redis.call('HSTRLEN', K .. 'job:' .. id, 'data')
    if #out > 1 and bytes + size > tonumber(ARGV[4]) then break end
    redis.call('ZREM', K .. 'wait', id)
    -- Without a payload somebody else deleted the key: there is nothing left to run.
    if size > 0 then
      bytes = bytes + size
      give(id, ARGV[base + #out])
      last[#last + 1] = id
    end
  end
end
-- Kept for longer than the locks, for a call that comes late.
redis.call('SET', took, table.concat(last, ' '), 'PX', int(ARGV[3] + 60000))

local first = redis.call('ZRANGE', K .. 'delayed', '0', '0', 'WITHSCORES')
local waits = redis.call('ZCARD', K .. 'wait') > 0
if waits then out[1] = 0 elseif first[2] then out[1] = math.max(first[2] - now, 0) end
-- Another worker is to look when jobs are left, or when this one is full and cannot wait for the next delayed job.
if waits or (first[2] and #out > wanted) then wake() end
return {ended, out}
