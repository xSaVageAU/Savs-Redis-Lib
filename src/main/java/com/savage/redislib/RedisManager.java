package com.savage.redislib;

import com.google.gson.Gson;
import com.savage.redislib.config.RedisConfig;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.pubsub.api.async.RedisPubSubAsyncCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

public class RedisManager {
    public static final Logger LOGGER = LoggerFactory.getLogger("Savs-Redis-Lib");
    private static RedisClient redisClient;
    private static StatefulRedisConnection<String, String> connection;
    private static StatefulRedisPubSubConnection<String, String> pubSubConnection;
    private static final Gson gson = new Gson();

    private static final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "SavsRedis-Scheduler");
        t.setDaemon(true);
        return t;
    });
    private static final Map<String, BiConsumer<String, String>> listeners = new ConcurrentHashMap<>();

    private static int retryAttempt = 0;
    private static final int MAX_RETRY_DELAY = 10000;
    private static volatile boolean isExpectedDisconnect = false;

    public static void init() {
        RedisConfig.load();
        
        String host = RedisConfig.INSTANCE.host;
        int port = RedisConfig.INSTANCE.port;
        String password = RedisConfig.INSTANCE.password;
        
        RedisURI.Builder builder = RedisURI.builder()
                .withHost(host)
                .withPort(port)
                .withTimeout(Duration.ofMillis(RedisConfig.INSTANCE.timeout_ms));
        
        if (password != null && !password.isEmpty()) {
            builder.withPassword(password);
        }
        
        // Optional: Client Name
        if (RedisConfig.INSTANCE.client_name != null) {
            builder.withClientName(RedisConfig.INSTANCE.client_name);
        }

        RedisURI uri = builder.build();
        redisClient = RedisClient.create(uri);

        // DISABLE Lettuce's AutoReconnect to control behavior precisely
        redisClient.setOptions(io.lettuce.core.ClientOptions.builder()
                .autoReconnect(false) 
                .build());

        connect();
    }

    public static void connect() {
        isExpectedDisconnect = true;
        closeConnections();
        isExpectedDisconnect = false;

        try {
            connection = redisClient.connect();
            LOGGER.info("Redis Command Connection established.");

            pubSubConnection = redisClient.connectPubSub();
            LOGGER.info("Redis PubSub Connection established.");

            // Add Listener Adapter
            pubSubConnection.addListener(new RedisPubSubAdapter<String, String>() {
                @Override
                public void message(String channel, String message) {
                    BiConsumer<String, String> listener = listeners.get(channel);
                    if (listener != null) {
                        try {
                            listener.accept(channel, message);
                        } catch (Exception e) {
                            LOGGER.error("Error processing Redis message on channel " + channel, e);
                        }
                    }
                }
            });

            // Resubscribe to existing channels
            if (!listeners.isEmpty()) {
                RedisPubSubAsyncCommands<String, String> async = pubSubConnection.async();
                for (String channel : listeners.keySet()) {
                    async.subscribe(channel);
                }
            }

            // Watchdog
            addConnectionListener(connection);
            addConnectionListener(pubSubConnection);

            // Stability Reset
            scheduler.schedule(() -> {
                if (isConnected()) {
                    retryAttempt = 0;
                }
            }, 5, TimeUnit.SECONDS);

        } catch (Exception e) {
            LOGGER.warn("Failed to connect to Redis: " + e.getMessage());
            scheduleReconnect();
        }
    }

    private static void addConnectionListener(io.lettuce.core.api.StatefulConnection<?, ?> conn) {
        conn.addListener(new io.lettuce.core.RedisConnectionStateListener() {
            public void onRedisDisconnected(io.lettuce.core.RedisChannelHandler<?, ?> c) {
                if (!isExpectedDisconnect) scheduleReconnect();
            }
            public void onRedisExceptionCaught(io.lettuce.core.RedisChannelHandler<?, ?> c, Throwable t) {}
        });
    }

    public static synchronized void scheduleReconnect() {
        if (redisClient == null) return; // Shutdown mode

        long delay = Math.min(1000L * (1L << retryAttempt), MAX_RETRY_DELAY);
        retryAttempt++;

        LOGGER.warn("[Savs-Redis] Connection lost. Reconnecting in " + (delay/1000) + "s... (Attempt " + retryAttempt + ")");

        scheduler.schedule(() -> {
            connect();
        }, delay, TimeUnit.MILLISECONDS);
    }

    private static void closeConnections() {
        try {
            if (connection != null) connection.close();
            if (pubSubConnection != null) pubSubConnection.close();
        } catch (Exception ignored) {}
    }

    public static boolean isConnected() {
        return connection != null && connection.isOpen();
    }

    // --- Public API Glue ---

    public static void subscribe(String channel, BiConsumer<String, String> callback) {
        listeners.put(channel, callback);
        if (pubSubConnection != null && pubSubConnection.isOpen()) {
            pubSubConnection.async().subscribe(channel);
        }
    }

    public static void publish(String channel, String message) {
        if (isConnected()) {
            connection.async().publish(channel, message);
        }
    }
    
    public static java.util.Set<String> getSetMembers(String key) {
        if (isConnected()) {
            return connection.sync().smembers(key);
        }
        return java.util.Collections.emptySet();
    }
    
    public static void forceReconnect() {
        scheduleReconnect();
    }

    public static StatefulRedisConnection<String, String> getConnection() {
        return connection;
    }

    public static void shutdown() {
        isExpectedDisconnect = true; // Prevent retry loop
        if (redisClient != null) {
            // Force shutdown with 100ms quiet period, 2s timeout
            redisClient.shutdown(Duration.ofMillis(100), Duration.ofSeconds(2));
        }
        scheduler.shutdownNow();
    }
}
