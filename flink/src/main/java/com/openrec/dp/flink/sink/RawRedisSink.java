package com.openrec.dp.flink.sink;

import java.util.Properties;
import java.util.Arrays;
import java.util.Collections;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;

import com.openrec.dp.feature.process.ServingProjection;
import com.openrec.dp.feature.process.NewItemIndex;
import com.openrec.dp.feature.process.NewItemProjection;

import com.openrec.dp.feature.process.FeatureChanges;
import redis.clients.jedis.JedisPooled;

/** Maintains serving entities in Redis and the Cluster New delta in Elasticsearch. */
public class RawRedisSink extends RichSinkFunction<String> {
    private final String type;
    private final String host;
    private final int port;
    private final boolean track;
    private final Properties indexSettings;
    private transient NewItemIndex index;
    private transient JedisPooled jedis;

    public RawRedisSink(String type, Properties p) {
        this.type = type;
        track = FeatureChanges.enabled(p);
        host = p.getProperty("redis.host");
        port = Integer.parseInt(p.getProperty("redis.port"));
        indexSettings = "item".equals(type) ? NewItemIndex.settings(p) : null;
    }

    @Override
    public void open(OpenContext parameters) {
        jedis = new JedisPooled(host, port);
        index = indexSettings == null ? null : new NewItemIndex(indexSettings);
        if (index != null) {
            index.prepare();
        }
    }

    @Override
    public void invoke(String json, Context context) {
        ServingProjection.write(new ServingProjection.Store() {
            public boolean acceptMutation(String key, long occurredAt, boolean deleted) {
                return RawRedisSink.acceptMutation(jedis, key, occurredAt, deleted);
            }

            public boolean index(NewItemProjection mutation) {
                return index.write(mutation);
            }

            public void commitItem(String key, String fence, String value) {
                FeatureChanges.commitItem(jedis::eval, key, fence, value, track);
            }

            public void set(String key, String value) {
                if (track) {
                    FeatureChanges.write(jedis::eval, key, value);
                } else {
                    jedis.set(key, value);
                }
            }

            public void del(String key) {
                if (track) {
                    FeatureChanges.write(jedis::eval, key, "");
                } else {
                    jedis.del(key);
                }
            }

            public void zadd(String key, double score, String member) {
                jedis.zadd(key, score, member);
            }

            public void zrem(String key, String member) {
                jedis.zrem(key, member);
            }

        }, type, json);
    }

    private static boolean acceptMutation(JedisPooled jedis, String key, long occurredAt, boolean deleted) {
        String script =
            "local old=redis.call('GET',KEYS[1]); " + "local incoming=tonumber(ARGV[1]); local tomb=tonumber(ARGV[2]); "
                + "if old then local sep=string.find(old,':'); local ts=tonumber(string.sub(old,1,sep-1)); "
                + "local was_tomb=tonumber(string.sub(old,sep+1)); "
                + "if incoming < ts or (incoming == ts and tomb < was_tomb) then return 0 end end; "
                + "redis.call('SET',KEYS[1],ARGV[1]..':'..ARGV[2]); return 1";
        Object result = jedis.eval(script, Collections.singletonList(key),
            Arrays.asList(Long.toString(occurredAt), deleted ? "1" : "0"));
        return Long.valueOf(1L).equals(result);
    }

    @Override
    public void close() {
        if (index != null) {
            index.close();
        }
        if (jedis != null) {
            jedis.close();
        }
    }
}
