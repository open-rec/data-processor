package com.openrec.dp.feature;

import java.io.Serial;
import java.io.Serializable;

/** A validated raw entity together with its stable HBase row key. */
public class EntityRecord implements Serializable {
    // Preserve the serialized form written by v0.2.6.
    @Serial
    private static final long serialVersionUID = -4345042929801059932L;

    private final String type;
    private final String rowKey;
    private final String json;

    public EntityRecord(String type, String rowKey, String json) {
        this.type = type;
        this.rowKey = rowKey;
        this.json = json;
    }

    public String getType() {
        return type;
    }

    public String getRowKey() {
        return rowKey;
    }

    public String getJson() {
        return json;
    }
}
