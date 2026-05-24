--[[
  fixed-window.lua
  Atomic check-and-increment for a fixed-window frequency cap.

  KEYS[1]  = Redis key, e.g. "fc:ua:{user_id}:{ad_id}:2026-05-24"
  ARGV[1]  = limit        (integer)
  ARGV[2]  = window_ttl   (seconds; set on key creation, refreshed each write)

  Returns:
    1   → eligible (count was below limit; key incremented)
    0   → capped   (count was at or above limit; key not modified)
   -1   → error    (should not happen; defensive)
--]]

local key   = KEYS[1]
local limit = tonumber(ARGV[1])
local ttl   = tonumber(ARGV[2])

if not limit or not ttl then
  return -1
end

-- GET current count (nil → 0)
local raw   = redis.call('GET', key)
local count = tonumber(raw) or 0

if count >= limit then
  return 0  -- capped
end

-- Increment atomically
local new_count = redis.call('INCR', key)

-- Set TTL only on first creation (INCR returns 1) or refresh it every write
-- Using EXPIRE unconditionally to handle clock-skew edge cases
redis.call('EXPIRE', key, ttl)

return 1  -- eligible
