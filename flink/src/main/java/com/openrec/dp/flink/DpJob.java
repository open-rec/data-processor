package com.openrec.dp.flink;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.openrec.dp.flink.job.EntityProjectionJob;
import com.openrec.dp.flink.job.FeatureAggregationJob;
import com.openrec.dp.flink.source.KafkaEntitySource;
import com.openrec.dp.process.FeatureChanges;
import com.openrec.dp.util.JobProperties;

/** Compatible entry point assembling entity projection and feature aggregation. */
public class DpJob {
    public static void main(String[] args) throws Exception {
        Properties p = JobProperties.load(Thread.currentThread().getContextClassLoader(), StandardCharsets.UTF_8, args);
        FeatureChanges.configure(p);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        String checkpointDir = p.getProperty("checkpoint.directory", "").trim();
        if (!checkpointDir.isEmpty()) {
            Configuration storage = new Configuration();
            storage.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
            storage.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
            env.configure(storage);
        }
        env.setParallelism(Integer.parseInt(p.getProperty("job.parallelism", "2")));
        env.enableCheckpointing(Long.parseLong(p.getProperty("checkpoint.interval.ms", "60000")),
            CheckpointingMode.EXACTLY_ONCE);

        DataStream<String> users = KafkaEntitySource.read(env, p, "kafka.user.topic", "user");
        DataStream<String> items = KafkaEntitySource.read(env, p, "kafka.item.topic", "item");
        DataStream<String> events = KafkaEntitySource.read(env, p, "kafka.event.topic", "event");
        EntityProjectionJob.attach(users, "user", p);
        EntityProjectionJob.attach(items, "item", p);
        EntityProjectionJob.attach(events, "event", p);

        if (Boolean.parseBoolean(p.getProperty("hive.enabled", "true"))) {
            KafkaEntitySource.read(env, p, "kafka.experiment.topic", "experiment")
                .sinkTo(com.openrec.dp.flink.sink.HistoryFileSink.entityFileSink(p, "experiment"));
        }

        FeatureAggregationJob.attach(events, p);
        env.execute("openrec-flink-realtime-features");
    }
}
