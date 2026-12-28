package com.openrec.dp.feature.process;

import java.util.List;
import java.util.Properties;

/** A bounded Redis Stream of changed keys. Each rank process follows its own cursor. */
public final class FeatureChanges {
    private FeatureChanges() {}

    public static final String STREAM = "openrec:feature-changes";
    private static final String ENABLED = "feature.changes.enabled";

    // The journal contains IDs only. Redis runs the write and notification atomically.
    // An item that lost its fence while writing ES must publish neither.
    // Each value or fence argument has a matching key. A trailing key enables XADD.
    private static final String WRITE = """
        if #ARGV >= 2 and redis.call('GET',KEYS[2]) ~= ARGV[2] then return 0 end
        if ARGV[1] == '' then redis.call('DEL',KEYS[1]) else redis.call('SET',KEYS[1],ARGV[1]) end
        if #KEYS > #ARGV then redis.call('XADD',KEYS[#KEYS],'MAXLEN','~',50000,'*','key',KEYS[1]) end
        return 1
        """;

    /** Resolve the setting on the driver, before Spark or Flink serializes the job. */
    public static void configure(Properties properties) {
        if (properties.containsKey(ENABLED))
            return;
        double seconds = Double.parseDouble(System.getenv().getOrDefault("FEATURE_DELTA_SECONDS", "0"));
        if (!Double.isFinite(seconds) || seconds < 0)
            throw new IllegalArgumentException("FEATURE_DELTA_SECONDS must be finite and non-negative");
        properties.setProperty(ENABLED, Boolean.toString(seconds > 0));
    }

    public static boolean enabled(Properties properties) {
        return Boolean.parseBoolean(properties.getProperty(ENABLED, "false"));
    }

    @FunctionalInterface
    public interface Eval {
        Object call(String script, List<String> keys, List<String> args);
    }

    public static void write(Eval redis, String key, String value) {
        redis.call(WRITE, List.of(key, STREAM), List.of(value));
    }

    public static void commitItem(Eval redis, String key, String fence, String value, boolean track) {
        redis.call(WRITE, track ? List.of(key, "mutation:" + key, STREAM) : List.of(key, "mutation:" + key),
            List.of(value, fence));
    }
}
