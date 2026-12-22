-- script: counts
-- Returns the number of waiting, delayed, active and failed jobs, and of workers.
return {
  redis.call('ZCARD', K .. 'wait'), redis.call('ZCARD', K .. 'delayed'), redis.call('ZCARD', K .. 'active'),
  redis.call('ZCARD', K .. 'failed'), redis.call('ZCOUNT', K .. 'workers', '(' .. int(now), '+inf')
}
