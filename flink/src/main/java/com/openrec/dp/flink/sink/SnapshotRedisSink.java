package com.openrec.dp.flink.sink;

import java.util.Properties;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;

import com.openrec.dp.feature.FeatureJson;
import com.openrec.dp.feature.FeatureSnapshot;

import com.openrec.dp.feature.process.FeatureChanges;
import redis.clients.jedis.JedisPooled;

public class SnapshotRedisSink extends RichSinkFunction<FeatureSnapshot> {
    private final String host;
    private final int port;
    private final boolean track;
    private transient JedisPooled jedis;

    public SnapshotRedisSink(Properties p) {
        track = FeatureChanges.enabled(p);
        host = p.getProperty("redis.host");
        port = Integer.parseInt(p.getProperty("redis.port"));
    }

    @Override
    public void open(OpenContext parameters) {
        jedis = new JedisPooled(host, port);
    }

    @Override
    public void invoke(FeatureSnapshot value, Context context) {
        if (track) {
            FeatureChanges.write(jedis::eval, value.redisKey(), FeatureJson.toJson(value));
        } else {
            jedis.set(value.redisKey(), FeatureJson.toJson(value));
        }
    }

    @Override
    public void close() {
        if (jedis != null) {
            jedis.close();
        }
    }
}
