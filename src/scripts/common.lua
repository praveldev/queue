-- Starts every script. KEYS[1] is what the keys of the queue begin with. Numbers go through `int`, because Lua writes
-- them with 14 digits only.
local K = KEYS[1]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)

-- Writes a whole number with all its digits.
local function int(n) return string.format('%.0f', n) end

-- Wakes one worker that waits for the marker.
local function wake() redis.call('ZADD', K .. 'marker', '0', '1') end

-- Puts a job at its place among the waiting ones.
local function enqueue(id)
  local job = K .. 'job:' .. id
  redis.call('ZADD', K .. 'wait', redis.call('HGET', job, 'score'), id)
  redis.call('HSET', job, 'state', 'waiting')
  wake()
end

-- Puts a job in the failed list.
local function fail(id, text)
  redis.call('ZADD', K .. 'failed', int(now), id)
  redis.call('HSET', K .. 'job:' .. id, 'state', 'failed', 'error', text)
end

-- Notes that a process works on the queue, for `period` milliseconds, and forgets those that stopped.
local function alive(worker, period)
  redis.call('ZREMRANGEBYSCORE', K .. 'workers', '-inf', int(now))
  redis.call('ZADD', K .. 'workers', int(now + period), worker)
end

-- Ends an attempt. From ARGV[at] on: id, token, how it ended, the error, the pause. Returns 0, without a change, when the
-- token is not the current one.
local function finish(at)
  local id = ARGV[at]
  local job = K .. 'job:' .. id
  if redis.call('HGET', job, 'token') ~= ARGV[at + 1] then return 0 end
  redis.call('ZREM', K .. 'active', id)
  redis.call('HDEL', job, 'token')
  local how = ARGV[at + 2]
  if how == 'completed' then
    local keep = tonumber(redis.call('HGET', job, 'keep'))
    if keep > 0 then
      redis.call('HDEL', job, 'data', 'error')
      redis.call('HSET', job, 'state', 'completed')
      redis.call('PEXPIRE', job, int(keep))
    else
      redis.call('DEL', job)
    end
  elseif how == 'release' then
    enqueue(id)
  else
    redis.call('HINCRBY', job, 'made', '1')
    if how == 'failed' then
      fail(id, ARGV[at + 3])
    elseif tonumber(ARGV[at + 4]) > 0 then
      redis.call('ZADD', K .. 'delayed', int(now + ARGV[at + 4]), id)
      redis.call('HSET', job, 'state', 'delayed', 'error', ARGV[at + 3])
      wake()
    else
      redis.call('HSET', job, 'error', ARGV[at + 3])
      enqueue(id)
    end
  end
  return 1
end

