package simpledb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func runFullSuite(t *testing.T, c *Client) {
	ctx := context.Background()

	h, err := c.Health(ctx)
	if err != nil {
		t.Fatalf("Health failed: %v", err)
	}
	if h["status"] != "ok" {
		t.Fatalf("expected status=ok, got %v", h)
	}

	_, err = c.Query(ctx, "DROP TABLE IF EXISTS go_sdk_items", nil, nil)
	if err != nil {
		t.Fatalf("DROP TABLE failed: %v", err)
	}
	_, err = c.Query(ctx, "CREATE TABLE go_sdk_items (id INT PRIMARY KEY, name VARCHAR(64), qty INT)", nil, nil)
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// Parameterized INSERT + auto-RYW LSN tracking
	ins, err := c.Query(ctx, "INSERT INTO go_sdk_items VALUES (?, ?, ?), (?, ?, ?)", []any{1, "widget", 10, 2, "gadget", 25}, nil)
	if err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	if ins.RowsAffected != 2 || c.LastLSN() == 0 {
		t.Fatalf("unexpected insert result: %+v, lastLSN=%d", ins, c.LastLSN())
	}

	// Read-Your-Writes query via replica/auto
	sel, err := c.Query(ctx, "SELECT id, name, qty FROM go_sdk_items WHERE id = ?", []any{2}, nil)
	if err != nil {
		t.Fatalf("SELECT failed: %v", err)
	}
	if len(sel.Rows) != 1 || sel.Rows[0][1] != "gadget" {
		t.Fatalf("unexpected select rows: %+v", sel.Rows)
	}
	if len(sel.Columns) != 3 || sel.Columns[0].DataType != "INT" {
		t.Fatalf("expected ColumnMeta.DataType='INT' from wire 'type' field, got %+v", sel.Columns)
	}

	// Pipelined QueryBatch
	qb, err := c.QueryBatch(ctx, []Statement{
		{SQL: "SELECT COUNT(*) FROM go_sdk_items"},
		{SQL: "SELECT SUM(qty) FROM go_sdk_items"},
	}, nil)
	if err != nil {
		t.Fatalf("QueryBatch failed: %v", err)
	}
	if len(qb.Results) != 2 {
		t.Fatalf("expected 2 batch results, got %d", len(qb.Results))
	}

	// Atomic 1-RTT TxBatch
	tb, err := c.TxBatch(ctx, []Statement{
		{SQL: "UPDATE go_sdk_items SET qty = qty + ? WHERE id = ?", Params: []any{5, 1}},
		{SQL: "INSERT INTO go_sdk_items VALUES (?, ?, ?)", Params: []any{3, "sprocket", 7}},
	}, &TxOptions{Isolation: IsolationRepeatableRead}, nil)
	if err != nil {
		t.Fatalf("TxBatch failed: %v", err)
	}
	if tb.CommitLSN == 0 {
		t.Fatalf("expected non-zero commit LSN")
	}

	// Interactive WithTransaction + SAVEPOINT + ROLLBACK TO SAVEPOINT
	commitLSN, err := c.WithTransaction(ctx, &TxOptions{Isolation: IsolationRepeatableRead}, func(tx *Tx) error {
		if _, err := tx.Query(ctx, "INSERT INTO go_sdk_items VALUES (4, 'kept', 100)", nil, nil); err != nil {
			return err
		}
		if err := tx.Savepoint(ctx, "sp1"); err != nil {
			return err
		}
		if _, err := tx.Query(ctx, "INSERT INTO go_sdk_items VALUES (5, 'rolled_back', 999)", nil, nil); err != nil {
			return err
		}
		if err := tx.RollbackToSavepoint(ctx, "sp1"); err != nil {
			return err
		}
		return tx.ReleaseSavepoint(ctx, "sp1")
	})
	if err != nil {
		t.Fatalf("WithTransaction failed: %v", err)
	}
	if commitLSN == 0 {
		t.Fatalf("expected commitLSN > 0")
	}

	// Streaming NDJSON verification
	var streamed [][]any
	hdr, err := c.QueryStream(ctx, "SELECT id, name, qty FROM go_sdk_items ORDER BY id", nil, nil, func(row []any) error {
		streamed = append(streamed, row)
		return nil
	})
	if err != nil {
		t.Fatalf("QueryStream failed: %v", err)
	}
	if len(hdr.Columns) != 3 || len(streamed) != 4 {
		t.Fatalf("expected 4 streamed rows (id 1..4, id 5 rolled back), got %d: %+v", len(streamed), streamed)
	}
}

func TestLiveHTTP(t *testing.T) {
	url := os.Getenv("SIMPLEDB_URL")
	if url == "" {
		t.Skip("SIMPLEDB_URL not set; skipping live Go SDK integration test")
	}
	c, err := NewClient(Config{URL: url, Tenant: "default"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	runFullSuite(t, c)
}

func TestLiveMTLS(t *testing.T) {
	url := os.Getenv("SIMPLEDB_MTLS_URL")
	if url == "" {
		t.Skip("SIMPLEDB_MTLS_URL not set; skipping live mTLS Go SDK test")
	}
	c, err := NewClient(Config{
		URL:            url,
		Tenant:         "default",
		CACertPath:     os.Getenv("SIMPLEDB_CA_CERT"),
		ClientCertPath: os.Getenv("SIMPLEDB_CLIENT_CERT"),
		ClientKeyPath:  os.Getenv("SIMPLEDB_CLIENT_KEY"),
	})
	if err != nil {
		t.Fatalf("NewClient mTLS: %v", err)
	}
	runFullSuite(t, c)
}

func TestWithTransactionNoDoubleCommitOnAmbiguous503(t *testing.T) {
	var commitCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/tx/begin":
			_, _ = w.Write([]byte(`{"tx_id":"tx-1","read_lsn":1,"expires_in_secs":30,"node_role":"primary"}`))
		case "/v1/query":
			_, _ = w.Write([]byte(`{"columns":[],"rows":[],"rows_affected":1,"lsn":2,"node_role":"primary","execution_ms":0.1}`))
		case "/v1/tx/commit":
			commitCalls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":1205,"sql_state":"HY000","message":"ambiguous","retryable":true}}`))
		case "/v1/tx/rollback":
			_, _ = w.Write([]byte(`{"rolled_back":true}`))
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{URL: srv.URL, MaxRetries: 2, BaseBackoff: 5 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	var fnCalls atomic.Int32
	_, err = c.WithTransaction(context.Background(), nil, func(tx *Tx) error {
		fnCalls.Add(1)
		_, qerr := tx.Query(context.Background(), "INSERT INTO x VALUES (1)", nil, nil)
		return qerr
	})
	if err == nil {
		t.Fatalf("expected commit error")
	}
	if got := fnCalls.Load(); got != 1 {
		t.Fatalf("WithTransaction re-ran closure on ambiguous commit 503: got %d calls, want 1", got)
	}
	if got := commitCalls.Load(); got != 3 {
		t.Fatalf("Commit should retry with same Idempotency-Key (3 attempts), got %d", got)
	}
}

func TestLooksLikeWriteEdgeCases(t *testing.T) {
	cases := []struct {
		sql  string
		want bool
	}{
		{"/*!50000 INSERT INTO t VALUES (1) */", true},
		{"/*! UPDATE t SET v = 1 */", true},
		{"SELECT * FROM t FOR\nUPDATE", true},
		{"SELECT * FROM t FOR\tSHARE", true},
		{"SELECT * FROM t LOCK\nIN  SHARE\tMODE", true},
		{"SELECT --1", false},
		{"/*+ MAX_EXECUTION_TIME(500) */ SELECT 1", false},
		{"/*!50000 SELECT 1 */", false},
	}
	for _, tc := range cases {
		if got := looksLikeWrite(tc.sql); got != tc.want {
			t.Fatalf("looksLikeWrite(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}
