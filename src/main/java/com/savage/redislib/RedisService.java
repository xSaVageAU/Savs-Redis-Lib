package com.savage.redislib;

import io.lettuce.core.api.StatefulRedisConnection;
import java.util.function.BiConsumer;

/**
 * Public API for Savs-Redis-Lib.
 * Use RedisService.get() to access.
 */
public class RedisService {
    private static final RedisService INSTANCE = new RedisService();

    public static RedisService get() {
        return INSTANCE;
    }

    public static boolean isReady() {
        return RedisManager.isConnected();
    }

    /**
     * Subscribe to a Redis Pub/Sub channel.
     * @param channel The channel name (e.g. "global:chat")
     * @param listener Callback (channel, message)
     */
    public void subscribe(String channel, BiConsumer<String, String> listener) {
        RedisManager.subscribe(channel, listener);
    }

    /**
     * Publish a message to a channel.
     * @param channel The channel name.
     * @param message The message (JSON string recommended).
     */
    public void publish(String channel, String message) {
        RedisManager.publish(channel, message);
    }

    /**
     * Set a key asynchronously.
     */
    public void setAsync(String key, String value) {
        if (isReady()) {
            RedisManager.getConnection().async().set(key, value);
        }
    }

    /**
     * Get a key synchronously (BLOCKING).
     * @param key The key.
     * @return The value or null.
     */
    public String getSync(String key) {
        if (!isReady()) return null;
        try {
            return RedisManager.getConnection().sync().get(key);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Set a key with TTL asynchronously.
     */
    public void setWithTTL(String key, String value, long ttlSeconds) {
        if (isReady()) {
            RedisManager.getConnection().async().setex(key, ttlSeconds, value);
        }
    }

    /**
     * Get the raw Lettuce connection for advanced usage.
     */
    public StatefulRedisConnection<String, String> getRawConnection() {
        return RedisManager.getConnection();
    }
}
