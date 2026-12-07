package io.simpledb.sdk;

public final class SimpleDbError extends RuntimeException {
    private final int httpStatus;
    private final int code;
    private final String sqlState;
    private final boolean retryable;

    public SimpleDbError(int httpStatus, int code, String sqlState, String message, boolean retryable) {
        super("SimpleDB error (HTTP " + httpStatus + ", code=" + code + ", sql_state=" + sqlState + "): " + message);
        this.httpStatus = httpStatus;
        this.code = code;
        this.sqlState = sqlState;
        this.retryable = retryable;
    }

    public int httpStatus() { return httpStatus; }
    public int code() { return code; }
    public String sqlState() { return sqlState; }
    public boolean isRetryable() { return retryable; }
}
