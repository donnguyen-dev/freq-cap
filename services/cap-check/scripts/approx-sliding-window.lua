--[[
  approx-sliding-window.lua
  Approximate sliding window using two fixed-window counters.

  Achieves ~1% boundary error with O(1) memory instead of O(N) sorted set.

  Formula:
    effective_count = current_count + previous_count × (1 - elapsed_fraction)

  KEYS[1]  = current window key,  e.g. "fc:ap:ua:{user}:{ad}:cur"
  KEYS[2]  = previous window key, e.g. "fc:ap:ua:{user}:{ad}:prv"
  ARGV[1]  = now_ms          (current unix timestamp in milliseconds)
  ARGV[2]  = window_start_ms (start of the current fixed window in ms)
  ARGV[3]  = window_ms       (window size in milliseconds)
  ARGV[4]  = limit           (integer)

  Returns:
    1   → eligible (effective count below limit; current window incremented)
    0   → capped
   -1   → error
--]]

local cur_key        = KEYS[1]
local prv_key        = KEYS[2]
local now_ms         = tonumber(ARGV[1])
local window_start   = tonumber(ARGV[2])
local window_ms      = tonumber(ARGV[3])
local limit          = tonumber(ARGV[4])

if not now_ms or not window_start or not window_ms or not limit then
  return -1
end

local cur_count = tonumber(redis.call('GET', cur_key)) or 0
local prv_count = tonumber(redis.call('GET', prv_key)) or 0

-- How far into the current window are we? (0.0 → 1.0)
local elapsed_fraction = (now_ms - window_start) / window_ms
if elapsed_fraction < 0 then elapsed_fraction = 0 end
if elapsed_fraction > 1 then elapsed_fraction = 1 end

-- Weighted count from previous window contributes less as time passes
local effective_count = cur_count + prv_count * (1 - elapsed_fraction)

if effective_count >= limit then
  return 0  -- capped
end

-- Increment current window counter
local new_count = redis.call('INCR', cur_key)

-- TTL: keep current key alive for 2 full windows (so it becomes the "previous" next window)
local ttl_seconds = math.ceil(window_ms * 2 / 1000) + 60
redis.call('EXPIRE', cur_key, ttl_seconds)

-- Ensure previous key also has a TTL (may be set by a prior window's script)
local prv_ttl = redis.call('TTL', prv_key)
if prv_ttl < 0 then
  redis.call('EXPIRE', prv_key, ttl_seconds)
end

return 1  -- eligible
