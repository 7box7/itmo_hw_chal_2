local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
if count <= tonumber(ARGV[2]) then
    redis.call('INCR', KEYS[2])
    return 1
end
redis.call('INCR', KEYS[3])
return 0

