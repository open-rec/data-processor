package com.openrec.dp.process;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import com.openrec.dp.feature.EntityMessage;
import com.openrec.dp.feature.EntityRecord;
import com.openrec.dp.util.FeatureJson;
import com.openrec.proto.biz.push.PushCmd;
import com.openrec.proto.model.Event;
import com.openrec.proto.model.Item;
import com.openrec.proto.model.User;

/** Decode Kafka envelopes and legacy entities once per sink, including delete operations. */
public final class EntityMessages {
    private EntityMessages() {}

    public static EntityMessage parse(String expectedType, String json) {
        if (json == null) {
            return null;
        }
        try {
            // Spark carries an older Gson where the static parseString helper is unavailable.
            JsonElement parsed = new JsonParser().parse(json);
            if (!parsed.isJsonObject()) {
                return null;
            }
            JsonObject object = parsed.getAsJsonObject();
            if (!object.has("schemaVersion")) {
                return new EntityMessage(expectedType, PushCmd.INSERT, 0L, json);
            }
            String type = object.get("entityType").getAsString();
            if (!expectedType.equals(type) || !object.has("data")) {
                return null;
            }
            PushCmd operation = PushCmd.valueOf(object.get("operation").getAsString());
            long occurredAt = object.has("occurredAt") ? object.get("occurredAt").getAsLong() : 0L;
            return new EntityMessage(type, operation, occurredAt, object.get("data").toString());
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    public static EntityRecord toRecord(EntityMessage message) {
        if (message == null) {
            return null;
        }
        String type = message.getEntityType();
        String json = message.getDataJson();
        if ("user".equals(type)) {
            User user = FeatureJson.fromJson(json, User.class);
            return user == null || blank(user.getId()) ? null : new EntityRecord(type, user.getId(), json);
        }
        if ("item".equals(type)) {
            Item item = FeatureJson.fromJson(json, Item.class);
            return item == null || blank(item.getId()) ? null : new EntityRecord(type, item.getId(), json);
        }
        if ("event".equals(type)) {
            Event event = FeatureJson.fromJson(json, Event.class);
            if (event == null || blank(event.getUserId()) || blank(event.getItemId())) {
                return null;
            }
            String key = !blank(event.getEventId()) ? event.getEventId()
                : part(event.getTime()) + "#" + event.getUserId() + "#" + event.getItemId() + "#"
                    + part(event.getScene()) + "#" + part(event.getType()) + "#" + part(event.getTraceId());
            return new EntityRecord(type, key, json);
        }
        return null;
    }

    private static String part(String value) {
        return value == null ? "" : value;
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
