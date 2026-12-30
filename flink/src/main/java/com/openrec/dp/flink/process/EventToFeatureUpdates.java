package com.openrec.dp.flink.process;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import com.openrec.dp.feature.FeatureUpdate;
import com.openrec.dp.process.FeatureUpdates;

public class EventToFeatureUpdates implements FlatMapFunction<String, FeatureUpdate> {
    @Override
    public void flatMap(String json, Collector<FeatureUpdate> out) {
        FeatureUpdates.fromJson(json).forEach(out::collect);
    }
}
