-- Copyright 2026 Cohavora Authors.
-- SPDX-License-Identifier: Apache-2.0

-- Go supplies the real script on stdin. Only Redis commands are simulated.
local publish = assert((loadstring or load)(io.read("*a"), "durable_once"))
KEYS = {"seq", "inbox", "marker"}
ARGV = {"604800", '"dm.message_created"', "100", '{"text":"first"}', "-501", '"bob"', "shard"}
local values, expiry, inbox, pushed = {}, {}, {}, {}
local now, inserts, denied = 0, 0, nil
redis = {error_reply = error}
local blocked
function redis.acl_check_cmd(cmd) return cmd ~= blocked end
-- Stable stand-ins for the two distinct test envelopes.
function redis.sha1hex(env)
	return string.format("%x", #env)
end
function redis.call(cmd, key, a, b, c)
	if cmd == denied then error("denied " .. cmd) end
	if cmd == "TYPE" then return {ok = next(inbox) and "zset" or "none"} end
	if cmd == "GET" then return values[key] end
	if cmd == "SET" then
		if denied == "confirm-inbox" and tostring(a):match("^pending:") then error("denied confirm-inbox") end
		if b == "EX" then expiry[key] = now + c * 1000 else assert(b == "KEEPTTL" and expiry[key]) end
		values[key] = tostring(a)
	elseif cmd == "PTTL" then
		return expiry[key] and expiry[key] - now or -1
	elseif cmd == "PEXPIRE" then
		expiry[key] = now + a
	elseif cmd == "INCR" then
		values[key] = tostring((tonumber(values[key]) or 0) + 1)
		return tonumber(values[key])
	elseif cmd == "ZRANGEBYSCORE" then
		assert(a == b)
		return {inbox[a]}
	elseif cmd == "ZCOUNT" then
		local from, count = tonumber(a:match("^%((%d+)$")), 0
		assert(from and b == "+inf")
		for score in pairs(inbox) do
			if score > from then count = count + 1 end
		end
		return count
	elseif cmd == "ZADD" then
		inserts, inbox[a] = inserts + 1, b
	elseif cmd == "ZREMRANGEBYRANK" then
		assert(a == 0 and b == -501)
		local scores = {}
		for score in pairs(inbox) do scores[#scores + 1] = score end
		table.sort(scores)
		for i = 1, #scores + b + 1 do inbox[scores[i]] = nil end
	elseif cmd == "PUBLISH" then
		assert(key == "shard")
		pushed[#pushed + 1] = a
	else
		error("unexpected command " .. cmd)
	end
end

local function reject(cmd)
	denied = cmd
	local ok, err = pcall(publish)
	denied = nil
	assert(not ok and tostring(err):find("denied " .. cmd, 1, true), tostring(err))
end

blocked = "PUBLISH"
assert(not pcall(publish))
blocked = nil
reject("SET")
assert(not values.seq and not values.marker and inserts == 0 and #pushed == 0)

reject("PUBLISH")
local pending, original, deadline = values.marker, inbox[1], expiry.marker
assert(values.seq == "1" and inserts == 1 and #pushed == 0)
assert(pending:match("^pending:1:%x+$") and original:find("first", 1, true))
assert(deadline == 604800000)

-- Changed retry data must not rewrite the inbox or the original deadline.
now, ARGV[3], ARGV[4] = 15000, "200", '{"text":"retry"}'
reject("SET")
assert(values.marker == pending and #pushed == 0)
assert(publish() == 1)
assert(tonumber(publish()) == 1) -- lost response after publication
assert(inserts == 1 and values.seq == "1" and inbox[1] == original)
assert(#pushed == 1 and pushed[1] == '{"userID":"bob","envelope":' .. original .. '}')
assert(expiry.marker == deadline and expiry.seq == deadline and expiry.inbox == deadline)

-- A different event at the same score must never be reused or overwritten.
values.marker, inbox[1] = pending, "unrelated"
assert(not pcall(publish))
assert(inbox[1] == "unrelated" and #pushed == 1 and inserts == 1)

-- Simulate normal inbox eviction while this event still needs live fanout.
values.seq, inbox[1] = "501", nil
for i = 2, 501 do inbox[i] = "later" end
assert(publish() == 1)
assert(inserts == 1 and inbox[501] == "later" and not inbox[1] and values.seq == "501")
assert(#pushed == 2 and pushed[2]:find('"seq":1,', 1, true))

-- ListSince exposes the sequence counter even when ZADD failed. A first
-- successful insert must sort strictly after any cursor already observable.
for _, newer in ipairs({0, 1, 500}) do
	values, expiry, inbox, pushed, inserts = {seq = "1"}, {}, {[1] = "earlier"}, {}, 0
	reject("ZADD")
	local failedCursor = tonumber(values.seq)
	local firstExpiry = expiry.marker
	assert(not inbox[2] and inserts == 0 and #pushed == 0)
	for i = 1, newer do inbox[failedCursor + i] = "later" end
	local since = failedCursor + newer
	values.seq = tostring(since)
	now = now + 1000
	local recovered = publish()
	assert(recovered > since and inbox[recovered], "recovery hidden behind ListSince cursor " .. since)
	assert(tonumber(values.seq) == recovered and inserts == 1 and #pushed == 1)
	assert(expiry.marker == firstExpiry and tonumber(publish()) == recovered and inserts == 1)
	if newer == 500 then
		assert(not inbox[failedCursor + 1] and inbox[failedCursor + 2] == "later")
	end
end

-- A successful ZADD is recoverable even if the very next SET failed.
values, expiry, inbox, pushed, inserts = {}, {}, {}, {}, 0
reject("confirm-inbox")
assert(values.marker:match("^reserved:1:") and inbox[1] and inserts == 1)
reject("PUBLISH")
assert(values.marker:match("^pending:1:") and inserts == 1)
assert(publish() == 1 and values.seq == "1" and inserts == 1 and #pushed == 1)
