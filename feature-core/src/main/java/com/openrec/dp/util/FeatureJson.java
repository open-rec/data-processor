package com.openrec.dp.util;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;

public final class FeatureJson {
    private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

    private FeatureJson() {}

    public static String toJson(Object value) {
        return GSON.toJson(value);
    }

    public static JsonElement toTree(Object value) {
        return GSON.toJsonTree(value);
    }

    public static <T> T fromJson(String value, Class<T> type) {
        if (value == null) {
            return null;
        }
        try {
            return GSON.fromJson(value, type);
        } catch (RuntimeException ignored) {
            return null;
        }
    }
}
