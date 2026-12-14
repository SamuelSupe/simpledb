package io.simpledb.sdk;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public final class QueryResult {
    public record ColumnMeta(String name, String dataType) {}

    public final List<ColumnMeta> columns;
    public final List<List<Object>> rows;
    public final long rowsAffected;
    public final Long lastInsertId;
    public final long lsn;
    public final String nodeRole;
    public final double executionMs;
    public final String traceId;
    public final List<QueryResult> results;

    public QueryResult(
            List<ColumnMeta> columns,
            List<List<Object>> rows,
            long rowsAffected,
            Long lastInsertId,
            long lsn,
            String nodeRole,
            double executionMs,
            String traceId
    ) {
        this(columns, rows, rowsAffected, lastInsertId, lsn, nodeRole, executionMs, traceId, List.of());
    }

    private QueryResult(List<ColumnMeta> columns, List<List<Object>> rows, long rowsAffected,
            Long lastInsertId, long lsn, String nodeRole, double executionMs, String traceId,
            List<QueryResult> results) {
        this.results = results;
        this.columns = columns;
        this.rows = rows;
        this.rowsAffected = rowsAffected;
        this.lastInsertId = lastInsertId;
        this.lsn = lsn;
        this.nodeRole = nodeRole;
        this.executionMs = executionMs;
        this.traceId = traceId;
    }

    @SuppressWarnings("unchecked")
    static QueryResult fromMap(Map<String, Object> m, String traceId) {
        List<ColumnMeta> cols = new ArrayList<>();
        Object rawCols = m.get("columns");
        if (rawCols instanceof List<?> lc) {
            for (Object item : lc) {
                if (item instanceof Map<?, ?> cm) {
                    Object rawType = cm.containsKey("type") ? cm.get("type") : cm.get("data_type");
                    cols.add(new ColumnMeta(String.valueOf(cm.get("name")), rawType != null ? String.valueOf(rawType) : ""));
                }
            }
        }
        List<List<Object>> rows = new ArrayList<>();
        Object rawRows = m.get("rows");
        if (rawRows instanceof List<?> lr) {
            for (Object r : lr) {
                if (r instanceof List<?> rowList) rows.add((List<Object>) rowList);
            }
        }
        long affected = asLong(m.get("rows_affected"), 0L);
        Long lid = m.get("last_insert_id") instanceof Number n ? n.longValue() : null;
        long lsn = asLong(m.get("lsn"), 0L);
        String role = m.get("node_role") != null ? String.valueOf(m.get("node_role")) : "primary";
        double execMs = m.get("execution_ms") instanceof Number n ? n.doubleValue() : 0.0;
        List<QueryResult> results = new ArrayList<>();
        if (m.get("results") instanceof List<?> items) {
            for (Object item : items) {
                if (item instanceof Map<?, ?> result) results.add(fromMap((Map<String, Object>) result, traceId));
            }
        }
        return new QueryResult(Collections.unmodifiableList(cols), rows, affected, lid, lsn, role, execMs,
                traceId, List.copyOf(results));
    }

    static long asLong(Object o, long def) {
        return o instanceof Number n ? n.longValue() : def;
    }
}
