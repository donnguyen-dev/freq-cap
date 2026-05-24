--[[
  sliding-window.lua
  Atomic check-and-increment for a sliding-window frequency cap
  using a Redis sorted set.

  Each member of the sorted set is a unique impression_id.
  The score is the event timestamp in milliseconds.

  KEYS[1]         = Redis key, e.g. "fc:sw:ua:{user_id}:{ad_id}"
  ARGV[1]         = now_ms         (current unix timestamp in milliseconds)
  ARGV[2]         = window_ms      (window size in milliseconds)
  ARGV[3]         = limit          (integer)
  ARGV[4]         = impression_id  (unique ID for this impression; used as ZSET member)

  Returns:
    1   → eligible (count was below limit; impression added to sorted set)
    0   → capped   (count was at or above limit; sorted set not modified)
   -1   → error    (bad arguments)
--]]

local key           = KEYS[1]
local now_ms        = tonumber(ARGV[1])
local window_ms     = tonumber(ARGV[2])
local limit         = tonumber(ARGV[3])
local impression_id = ARGV[4]

if not now_ms or not window_ms or not limit or not impression_id then
  return -1
end

local window_start = now_ms - window_ms

-- 1. Evict entries that fell outside the sliding window
redis.call('ZREMRANGEBYSCORE', key, 0, window_start)

-- 2. Count entries remaining in the window
local count = redis.call('ZCARD', key)

if count >= limit then
  return 0  -- capped
end

-- 3. Add this impression (ZADD NX: no-op if impression_id already present → dedup)
redis.call('ZADD', key, 'NX', now_ms, impression_id)

-- 4. Set TTL: window_size + 60s buffer (accounts for clock skew)
local ttl_seconds = math.ceil(window_ms / 1000) + 60
redis.call('EXPIRE', key, ttl_seconds)

return 1  -- eligible
