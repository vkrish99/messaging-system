package com.example.messaging.adapter.out.redis;

import com.example.messaging.domain.port.out.PresencePort;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Redis-backed presence. Uses a TTL so that sessions orphaned by a crashed node
 * (never got a DISCONNECT) eventually drop out. Clients are expected to heartbeat
 * via STOMP heartbeats -> the session interceptor refreshes the key.
 */
@Component
@RequiredArgsConstructor
public class RedisPresenceAdapter implements PresencePort {

    private static final String ONLINE = "ONLINE";

    private final StringRedisTemplate redis;

    @Value("${app.presence.key-prefix}")
    private String keyPrefix;

    @Value("${app.presence.ttl-seconds}")
    private long ttlSeconds;

    @Override
    public void markOnline(String userId) {
        redis.opsForValue().set(key(userId), ONLINE, Duration.ofSeconds(ttlSeconds));
    }

    @Override
    public void markOffline(String userId) {
        redis.delete(key(userId));
    }

    @Override
    public boolean isOnline(String userId) {
        return Boolean.TRUE.equals(redis.hasKey(key(userId)));
    }

    @Override
    public Set<String> onlineUsersIn(Set<String> userIds) {
        Set<String> keys = userIds.stream().map(this::key).collect(Collectors.toSet());
        // MGET in one RTT
        var values = redis.opsForValue().multiGet(keys);
        if (values == null) return Set.of();
        var it = userIds.iterator();
        var online = new java.util.HashSet<String>();
        for (String v : values) {
            String u = it.next();
            if (ONLINE.equals(v)) online.add(u);
        }
        return online;
    }

    private String key(String userId) {
        return keyPrefix + userId;
    }
}
