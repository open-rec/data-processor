package com.openrec.dp.flink.process;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import com.openrec.dp.feature.EventFeatureAccumulator;
import com.openrec.dp.feature.FeatureSnapshot;
import com.openrec.dp.feature.FeatureUpdate;

public class EventFeatureProcessFunction extends KeyedProcessFunction<String, FeatureUpdate, FeatureSnapshot> {
    private final boolean eventTimeSnapshots;

    public EventFeatureProcessFunction() {
        this(false);
    }

    public EventFeatureProcessFunction(boolean eventTimeSnapshots) {
        this.eventTimeSnapshots = eventTimeSnapshots;
    }

    private transient ValueState<EventFeatureAccumulator> state;

    @Override
    public void open(OpenContext parameters) {
        state = getRuntimeContext()
            .getState(new ValueStateDescriptor<>("event-feature-accumulator", EventFeatureAccumulator.class));
    }

    @Override
    public void processElement(FeatureUpdate value, Context context, Collector<FeatureSnapshot> out) throws Exception {
        EventFeatureAccumulator accumulator = state.value();
        if (accumulator == null) {
            accumulator = new EventFeatureAccumulator();
        }
        // A historical replay must keep the time buckets at the event clock.
        // Wall-clock expiry would discard the entire replay history.
        FeatureSnapshot latest = accumulator.add(value);
        out.collect(eventTimeSnapshots ? latest : accumulator.currentSnapshot());
        state.update(accumulator);
    }

    /** Deterministic batch adapter used by the cross-engine feature parity gate. */
    public static FeatureSnapshot aggregateForParity(Iterable<FeatureUpdate> values, long asOfTime) {
        EventFeatureAccumulator accumulator = new EventFeatureAccumulator();
        for (FeatureUpdate value : values) {
            accumulator.add(value);
        }
        return accumulator.snapshot(asOfTime);
    }
}
