package com.openrec.dp.feature;

import java.io.Serial;
import java.io.Serializable;

import com.openrec.proto.biz.push.PushCmd;

/** Decoded mutation with the original entity payload. */
public class EntityMessage implements Serializable {
    // Preserve the serialized form written by v0.2.6.
    @Serial
    private static final long serialVersionUID = 6541614721197655508L;

    private final String entityType;
    private final PushCmd operation;
    private final long occurredAt;
    private final String dataJson;

    public EntityMessage(String entityType, PushCmd operation, long occurredAt, String dataJson) {
        this.entityType = entityType;
        this.operation = operation;
        this.occurredAt = occurredAt;
        this.dataJson = dataJson;
    }

    public String getEntityType() {
        return entityType;
    }

    public PushCmd getOperation() {
        return operation;
    }

    public long getOccurredAt() {
        return occurredAt;
    }

    public String getDataJson() {
        return dataJson;
    }

    public boolean isDelete() {
        return operation == PushCmd.DELETE;
    }
}
