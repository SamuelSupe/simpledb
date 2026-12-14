package io.simpledb.sdk;

public final class SimpleDbError extends RuntimeException {
    private final int httpStatus;
    private final int code;
    private final String sqlState;
    private final boolean retryable;
    private final Integer statementIndex;

    public SimpleDbError(int httpStatus, int code, String sqlState, String message, boolean retryable) {
        this(httpStatus, code, sqlState, message, retryable, null);
    }

    public SimpleDbError(int httpStatus, int code, String sqlState, String message, boolean retryable, Integer statementIndex) {
        super("SimpleDB error (HTTP " + httpStatus + ", code=" + code + ", sql_state=" + sqlState + "): " + message);
        this.httpStatus = httpStatus;
        this.code = code;
        this.sqlState = sqlState;
        this.retryable = retryable;
        this.statementIndex = statementIndex;
    }

    public int httpStatus() { return httpStatus; }
    public int code() { return code; }
    public String sqlState() { return sqlState; }
    public Integer statementIndex() { return statementIndex; }
    public boolean isRetryable() { return retryable; }
}
