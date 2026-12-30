package com.openrec.dp.process;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import com.openrec.dp.feature.EntityMessage;
import com.openrec.dp.feature.FeatureUpdate;
import com.openrec.dp.util.FeatureJson;
import com.openrec.proto.model.Event;

public final class FeatureUpdates {
    private static final java.util.concurrent.atomic.LongAdder INVALID_VALUES =
        new java.util.concurrent.atomic.LongAdder();

    /** Process-local counter, once per input event before fan-out to entity keys. */
    public static long invalidValueCount() {
        return INVALID_VALUES.sum();
    }

    private FeatureUpdates() {}

    public static List<FeatureUpdate> fromJson(String json) {
        EntityMessage message = EntityMessages.parse("event", json);
        if (message == null) {
            return Collections.emptyList();
        }
        Event event = FeatureJson.fromJson(message.getDataJson(), Event.class);
        return fromEvent(event, message.isDelete(), message.getOccurredAt());
    }

    public static List<FeatureUpdate> fromEvent(Event event) {
        return fromEvent(event, false, 0L);
    }

    public static List<FeatureUpdate> fromEvent(Event event, boolean deleted, long mutationTime) {
        if (event == null || blank(event.getUserId()) || blank(event.getItemId())) {
            return Collections.emptyList();
        }
        Long time = parseLong(event.getTime());
        if (time == null) {
            return Collections.emptyList();
        }
        List<FeatureUpdate> updates = new ArrayList<>(3);
        updates.add(target("user", event.getUserId(), event.getItemId()));
        updates.add(target("item", event.getItemId(), event.getUserId()));
        if (!blank(event.getSessionId())) {
            updates.add(target("session", event.getSessionId(), event.getItemId()));
        }

        String identity = identity(event, time);
        double value = parseDouble(event.getValue());
        JsonObject context = itemContext(event);
        String category = context == null ? null : text(context, "category");
        String subcategory = context == null ? null : text(context, "subcategory");
        Double price = context == null ? null : number(context, "price");
        for (FeatureUpdate update : updates) {
            update.setScene(event.getScene());
            update.setEventType(event.getType());
            update.setEventTime(time);
            update.setValue(value);
            update.setEventIdentity(identity);
            update.setDeleted(deleted);
            update.setMutationTime(mutationTime);
            update.setCategory(category);
            update.setSubcategory(subcategory);
            if (price != null && price >= 0d) {
                update.setPrice(price);
                update.setHasPrice(true);
            }
        }
        return updates;
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static FeatureUpdate target(String entityType, String entityId, String counterpart) {
        FeatureUpdate update = new FeatureUpdate();
        update.setEntityType(entityType);
        update.setEntityId(entityId);
        update.setCounterpartId(counterpart);
        return update;
    }

    private static JsonObject itemContext(Event event) {
        try {
            JsonElement ext = FeatureJson.toTree(event.getExtFields());
            if (!ext.isJsonObject()) {
                return null;
            }
            JsonElement value = ext.getAsJsonObject().get("_openrecItemContext");
            return value != null && value.isJsonObject() ? value.getAsJsonObject() : null;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static String text(JsonObject value, String name) {
        JsonElement element = value.get(name);
        return element == null || element.isJsonNull() ? null : element.getAsString();
    }

    private static Double number(JsonObject value, String name) {
        try {
            double result = value.get(name).getAsDouble();
            return Double.isFinite(result) ? result : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    private static Long parseLong(String value) {
        try {
            double parsed = Double.parseDouble(value);
            return Double.isFinite(parsed) && parsed == Math.rint(parsed) ? (long)parsed : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    private static double parseDouble(String value) {
        try {
            double parsed = Double.parseDouble(value);
            if (Double.isFinite(parsed)) {
                return parsed;
            }
        } catch (NumberFormatException | NullPointerException ignored) {
            // The catalog specifies zero for missing and malformed event values.
        }
        INVALID_VALUES.increment();
        return 0d;
    }

    private static String identity(Event event, long time) {
        if (!blank(event.getEventId())) {
            return "event:" + event.getEventId();
        }
        return "fields:" + event.getUserId() + "\u001f" + event.getItemId() + "\u001f" + text(event.getScene())
            + "\u001f" + text(event.getType()) + "\u001f" + time + "\u001f" + text(event.getTraceId());
    }

    public static String identity(Event event) {
        if (event == null) {
            return null;
        }
        Long time = parseLong(event.getTime());
        return time == null ? null : identity(event, time);
    }

    private static String text(String value) {
        return value == null ? "" : value;
    }
}
