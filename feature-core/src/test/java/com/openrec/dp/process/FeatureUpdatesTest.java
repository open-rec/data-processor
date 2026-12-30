package com.openrec.dp.process;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.junit.Test;

import com.openrec.dp.feature.FeatureUpdate;

public class FeatureUpdatesTest {
    @Test
    public void fansOutOneMutationToUserItemAndSession() {
        long before = FeatureUpdates.invalidValueCount();
        List<FeatureUpdate> updates = FeatureUpdates.fromJson("""
            {"schemaVersion":1,"entityType":"event","operation":"DELETE","occurredAt":12345,
             "data":{"eventId":"e1","userId":"u","itemId":"i","sessionId":"s","time":"10",
             "value":"bad","extFields":{"_openrecItemContext":{"category":"news","price":3.5}}}}
            """);
        assertEquals(List.of("user:u", "item:i", "session:s"), updates.stream().map(FeatureUpdate::key).toList());
        assertEquals(before + 1, FeatureUpdates.invalidValueCount());
        for (FeatureUpdate update : updates) {
            assertEquals("event:e1", update.getEventIdentity());
            assertTrue(update.isDeleted());
            assertEquals(12345L, update.getMutationTime());
            assertEquals("news", update.getCategory());
            assertEquals(3.5d, update.getPrice(), 0d);
            assertEquals(0d, update.getValue(), 0d);
        }
    }

    @Test
    public void acceptsLegacyEventsAndRejectsForeignOrMalformedMessages() {
        String event = """
            {"userId":"u","itemId":"i","time":"10","value":"1"}
            """;
        List<FeatureUpdate> updates = FeatureUpdates.fromJson(event);
        assertEquals(2, updates.size());
        assertFalse(updates.get(0).isDeleted());
        assertEquals(0L, updates.get(0).getMutationTime());
        assertTrue(FeatureUpdates.fromJson("""
            {"schemaVersion":1,"entityType":"item","operation":"INSERT","data":%s}
            """.formatted(event)).isEmpty());
        assertTrue(FeatureUpdates.fromJson("{").isEmpty());
        assertTrue(FeatureUpdates.fromJson(null).isEmpty());
    }
}
