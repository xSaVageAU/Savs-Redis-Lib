package com.savage.redislib;

import net.fabricmc.api.ModInitializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SavsRedisLib implements ModInitializer {
	public static final String MOD_ID = "savs-redis-lib";
	public static final Logger LOGGER = LoggerFactory.getLogger(MOD_ID);

	@Override
	public void onInitialize() {
		LOGGER.info("Initializing Savs Redis Library...");
        
        try {
            RedisManager.init();
            
            // Register Shutdown Hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                LOGGER.info("Shutting down Redis connections...");
                RedisManager.shutdown();
            }));
            
        } catch (Exception e) {
            LOGGER.error("Failed to initialize Redis Lib", e);
        }
	}
}