package io.simpledb.sdk;

import java.util.Map;
import java.util.UUID;

public record ClusterIdentity(String clusterUuid, long generation) {
    public ClusterIdentity {
        var id = UUID.fromString(clusterUuid);
        if (!id.toString().equals(clusterUuid) || id.equals(new UUID(0L,0L)) || generation <= 0)
            throw new IllegalArgumentException("Invalid cluster identity");
    }

    Map<String,Object> json() {
        return Map.of("cluster_uuid", clusterUuid, "generation", generation);
    }
}
