package com.openrec.dp.feature;

import static org.junit.Assert.*;

import java.util.List;
import java.util.Properties;

import org.junit.Test;

import com.openrec.dp.feature.process.FeatureChanges;

public class FeatureChangesTest {
    @Test
    public void explicitJobSettingSurvivesDriverConfiguration() {
        Properties props = new Properties();
        assertFalse(FeatureChanges.enabled(props));
        for (boolean enabled : new boolean[] {false, true}) {
            props.setProperty("feature.changes.enabled", Boolean.toString(enabled));
            FeatureChanges.configure(props);
            assertEquals(enabled, FeatureChanges.enabled(props));
        }
    }

    @Test
    public void journalIsAnOptionalTrailingKeyAfterTheItemFence() {
        String item = "item:{a}";
        for (boolean enabled : new boolean[] {false, true}) {
            for (String value : List.of("{}", "")) {
                FeatureChanges.commitItem((script, keys, args) -> {
                    assertEquals(enabled ? List.of(item, "mutation:" + item, FeatureChanges.STREAM)
                        : List.of(item, "mutation:" + item), keys);
                    assertEquals(List.of(value, "123:true"), args);
                    return 1L;
                }, item, "123:true", value, enabled);
            }
        }
    }

    @Test
    public void projectionAndChangeAreSubmittedTogether() {
        String key = "feature:user:{u}";
        FeatureChanges.write((script, keys, args) -> {
            assertEquals(List.of(key, "openrec:feature-changes"), keys);
            assertEquals(List.of("value"), args);
            return 1L;
        }, key, "value");
    }
}
