package com.cache.app;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.time.ZoneId;

@ConfigurationProperties(prefix = "slatedb")
public record SlateDbProperties(String objectStoreUrl, String dbPath, Duration operationTimeout, ZoneId cacheZone) {
    public SlateDbProperties {
        if (objectStoreUrl == null || objectStoreUrl.isBlank()) {
            objectStoreUrl = "s3://slatedb";
        }
        if (dbPath == null || dbPath.isBlank()) {
            dbPath = "transaction-cache-example";
        }
        if (operationTimeout == null) {
            operationTimeout = Duration.ofSeconds(30);
        }
        if (cacheZone == null) {
            cacheZone = ZoneId.of("UTC");
        }
    }
}
