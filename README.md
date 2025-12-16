# Savs Redis Lib

A unified, version-agnostic Fabric library mod for handling Redis connections across the Savs ecosystem (Proxy, Chat, Economy, etc.).

## Features
- **Centralized Connection**: One connection pool for all mods.
- **Robust Reconnection**: Exponential backoff and "offline mode" protection.
- **Daemon Threads**: Ensures the process exits cleanly when the server stops.
- **Event-Driven API**: Simple `subscribe` and `publish` methods.

## Installation

### For Server Admins
1. Download `savs-redis-lib-x.x.x.jar`.
2. Place it in your server's `mods` folder.
3. Start the server.
4. Edit `config/savs-redis.json` to configure your Redis credentials.

### Configuration (`config/savs-redis.json`)
```json
{
  "host": "localhost",
  "port": 6379,
  "password": "",
  "timeout_ms": 5000,
  "client_name": "Savs-Node-01"
}
```

## Developer Usage

### 1. Add Dependency (`build.gradle`)
```gradle
repositories {
    maven { url 'https://jitpack.io' }
}

dependencies {
    modImplementation "com.github.xSaVageAU:savs-redis-lib:1.0.0"
}
```

### 2. Access the API
The library provides a singleton `RedisService`.

**Check Readiness:**
```java
if (RedisService.isReady()) {
    // ...
}
```

**Pub/Sub (Listening):**
```java
RedisService.get().subscribe("my:channel", (channel, message) -> {
    System.out.println("Received: " + message);
});
```

**Publishing:**
```java
RedisService.get().publish("my:channel", "Hello Redis!");
```

**Key-Value Operations:**
```java
// Async Set
RedisService.get().setAsync("player:uuid", "some data");

// Sync Get (Blocking)
String value = RedisService.get().getSync("player:uuid");
```
