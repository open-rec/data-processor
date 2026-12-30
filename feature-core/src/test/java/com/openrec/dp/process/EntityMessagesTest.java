package com.openrec.dp.process;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

import com.openrec.dp.feature.EntityMessage;
import com.openrec.dp.feature.EntityRecord;

public class EntityMessagesTest {
    private static EntityRecord recordOf(String type, String json) {
        return EntityMessages.toRecord(EntityMessages.parse(type, json));
    }

    @Test
    public void extractsStableEntityKeys() {
        assertEquals("u1", recordOf("user", "{\"id\":\"u1\"}").getRowKey());
        assertEquals("i1", recordOf("item", "{\"id\":\"i1\"}").getRowKey());
        assertEquals("t1", recordOf("event", "{\"eventId\":\"t1\",\"userId\":\"u1\",\"itemId\":\"i1\"}").getRowKey());
        assertEquals("10#u1#i1#home#click#",
            recordOf("event",
                "{\"time\":\"10\",\"userId\":\"u1\",\"itemId\":\"i1\",\"scene\":\"home\",\"type\":\"click\"}")
                .getRowKey());
    }

    @Test
    public void rejectsUnknownOrIncompleteEntities() {
        assertNull(recordOf("user", "{}"));
        assertNull(recordOf("event", "{\"userId\":\"u1\"}"));
        assertNull(recordOf("unknown", "{}"));
    }

    @Test
    public void parsesVersionedDeleteEnvelope() {
        String value = "{\"schemaVersion\":1,\"entityType\":\"item\","
            + "\"operation\":\"DELETE\",\"occurredAt\":1700000000000,\"data\":{\"id\":\"i1\"}}";
        EntityMessage message = EntityMessages.parse("item", value);
        assertTrue(message.isDelete());
        assertEquals("i1", EntityMessages.toRecord(message).getRowKey());
    }

    @Test
    public void preservesItemContentForRealtimeServing() {
        String value = "{\"id\":\"i1\",\"title\":\"Cold Start News\","
            + "\"category\":\"news\",\"subcategory\":\"local\"," + "\"tags\":\"breaking\",\"pubTime\":\"1700000000\"}";
        EntityRecord record = recordOf("item", value);
        assertEquals(value, record.getJson());
    }
}
