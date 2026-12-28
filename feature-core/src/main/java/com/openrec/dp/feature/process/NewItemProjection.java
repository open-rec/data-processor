package com.openrec.dp.feature.process;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

import com.openrec.proto.model.Item;

/** Latest item mutation, independent of the rotating offline recall aliases. */
public record NewItemProjection(String id, long version, Map<String, Object> source) {
    public static final String SUFFIX = "-new-live";
    public static final String MAPPING = """
        {"mappings":{"dynamic":"strict","properties":{
          "item":{"type":"keyword"},"scene":{"type":"keyword"},"enabled":{"type":"boolean"},
          "publish_time":{"type":"long"},"expire_time":{"type":"long"},"changed_at":{"type":"long"}
        }}}
        """;

    public static NewItemProjection of(Item item, long occurredAt, boolean deleted) {
        if (item.getId() == null || item.getId().isBlank() || occurredAt < 0) {
            throw new IllegalArgumentException("Invalid item mutation");
        }
        // A move must overwrite the old scene. Persist tombstones so an older
        // offline generation or a delayed upsert cannot resurrect a deletion.
        String id =
            Base64.getUrlEncoder().withoutPadding().encodeToString(item.getId().getBytes(StandardCharsets.UTF_8));
        long version = Math.addExact(Math.multiplyExact(occurredAt, 2L), deleted ? 2L : 1L);
        String scene = item.getScene() == null ? "" : item.getScene();
        long published = deleted ? 0 : seconds(item.getPubTime(), -1);
        long expires = deleted ? 0 : seconds(item.getExpireTime(), 0);
        boolean enabled = !deleted && !scene.isBlank() && item.getStatus() != 0 && published >= 0 && expires >= 0;
        return new NewItemProjection(id, version, Map.of("item", item.getId(), "scene", scene, "enabled", enabled,
            "publish_time", published, "expire_time", expires, "changed_at", occurredAt));
    }

    private static long seconds(String value, long missing) {
        if (value == null || value.isBlank()) {
            return missing;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }
}
