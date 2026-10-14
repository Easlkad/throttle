package redisstore

import "github.com/Easlkad/throttle/internal/codec"

// The script is one algorithm's Step in Lua, run atomically by Redis: KEYS[1]
// the key; ARGV the time in Unix nanoseconds ("" for the Redis clock), n,
// and p and q as in codec.Codec. The state is stored as numbers separated by
// commas. It returns the old state ("" for a new key), the new state and the
// time used; Go then runs the real Step on the old state and checks that it
// reaches the same new state.
//
// Lua numbers are float64, exact only up to 2^53. Durations fit (New checks),
// Unix nanoseconds (~1.8e18) do not. So the script never holds an absolute
// time as a number: it splits each into seconds and nanoseconds and works in
// nanoseconds relative to now, where every value it needs is small.
const prelude = `
local function split(s)
  if #s <= 9 then return 0, tonumber(s) end
  return tonumber(string.sub(s, 1, -10)), tonumber(string.sub(s, -9))
end

local now_sec, now_ns
if ARGV[1] == '' then
  local t = redis.call('TIME')
  now_sec, now_ns = tonumber(t[1]), tonumber(t[2]) * 1000
else
  now_sec, now_ns = split(ARGV[1])
end
local n, p, q = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])

-- rel turns an absolute time into nanoseconds after now (negative: before).
local function rel(s)
  local sec, ns = split(s)
  return (sec - now_sec) * 1e9 + (ns - now_ns)
end

-- abs turns nanoseconds after now back into an absolute time.
local function abs(d)
  local x = now_ns + d
  local ns = math.fmod(x, 1e9)
  if ns < 0 then ns = ns + 1e9 end
  local sec = now_sec + (x - ns) / 1e9
  if sec == 0 then return string.format('%d', ns) end
  return string.format('%d%09d', sec, ns)
end

local function int(x) return string.format('%d', x) end

-- a * b mod m without ever exceeding 2 * m.
local function mulmod(a, b, m)
  local r = 0
  while b > 0 do
    if math.fmod(b, 2) == 1 then r = math.fmod(r + a, m) end
    a = math.fmod(a * 2, m)
    b = math.floor(b / 2)
  end
  return r
end

-- wstart is the start of the window of length w that contains now, relative
-- to now: minus (now_sec * 1e9 + now_ns) mod w.
local function wstart(w)
  local m = mulmod(math.fmod(now_sec, w), math.fmod(1e9, w), w)
  return -math.fmod(m + math.fmod(now_ns, w), w)
end

local key = KEYS[1]
local old = redis.call('GET', key) or ''
local s = {}
for v in string.gmatch(old, '[^,]+') do s[#s + 1] = v end
local out, exp
`

// Each body reads s (the old state as strings) and sets out (the new state)
// and exp (when the key is back to full capacity, relative to now, or nil).
// It mirrors the Go Step with now at 0.
var bodies = map[codec.Kind]string{
	codec.TokenBucket: `
local full = p * q
local credit, t = full, 0
if #s > 0 and s[2] ~= '0' then
  local last = rel(s[2])
  t = math.max(0, last)
  credit = math.min(full, tonumber(s[1]) + (t - last))
end
if credit >= n * q then credit = credit - n * q end
out = {int(credit), abs(t)}
exp = t + full - credit
`,
	codec.LeakyBucket: `
local backlog = 0
if #s > 0 then backlog = math.max(0, rel(s[1])) end
if backlog + n * q <= p * q then backlog = backlog + n * q end
out = {abs(backlog)}
exp = backlog
`,
	codec.FixedWindow: `
local start, count = wstart(q), 0
if #s > 0 then
  local s0 = rel(s[1])
  if start <= s0 then start, count = s0, tonumber(s[2]) end
end
if count + n <= p then count = count + n end
out = {abs(start), int(count)}
if count > 0 then exp = start + q end
`,
	codec.SlidingWindowLog: `
local t = 0
if #s > 0 then t = math.max(0, rel(s[#s])) end
local log = {}
for _, x in ipairs(s) do
  if rel(x) > t - q then log[#log + 1] = x end
end
if #log + n <= p then
  local a = abs(t)
  for _ = 1, n do log[#log + 1] = a end
end
out = log
if #log > 0 then exp = rel(log[#log]) + q end
`,
	// Same float64 expression, in the same order, as the Go Step.
	codec.SlidingWindowCounter: `
local start, t, prev, curr = wstart(q), 0, 0, 0
if #s > 0 then
  local s0 = rel(s[1])
  if start < s0 then start, t = s0, s0 end
  if start == s0 then prev, curr = tonumber(s[3]), tonumber(s[2])
  elseif start == s0 + q then prev = tonumber(s[2]) end
end
if prev * (q - (t - start)) / q + curr + n <= p then curr = curr + n end
out = {abs(start), int(curr), int(prev)}
if curr > 0 then exp = start + 2 * q elseif prev > 0 then exp = start + q end
`,
}

// The key lives until the state is back to full capacity, rounded up to the
// next millisecond. PX is relative to the Redis clock, so it also works with
// an injected clock: a key kept longer is harmless, a stale state decides
// exactly like a new key.
const epilogue = `
local value = table.concat(out, ',')
if exp and exp > 0 then
  redis.call('SET', key, value, 'PX', math.floor(exp / 1e6) + 1)
else
  redis.call('DEL', key)
end
return {old, value, abs(0)}
`

func script(kind codec.Kind) string { return prelude + bodies[kind] + epilogue }
