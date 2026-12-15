package simpledb

import (
	"context"
	"encoding/json"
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

	script, err := c.Query(ctx, "SELECT ? AS msg; SELECT COUNT(*) FROM go_sdk_items", []any{"a;b"}, nil)
	if err != nil || len(script.Results) != 2 || script.Results[0].Rows[0][0] != "a;b" || script.Results[1].Rows[0][0] != int64(2) {
		t.Fatalf("unexpected script results: %+v, err: %v", script, err)
	}

	_, err = c.Query(ctx, "SELECT 1; INSERT INTO go_sdk_items VALUES (1, 'dup', 0); DELETE FROM go_sdk_items", nil, nil)
	if failure, ok := err.(*Error); !ok || failure.Code != 1062 || failure.StatementIndex != 2 {
		t.Fatalf("expected duplicate key in statement 2, got %v", err)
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

func TestMixedWatermarks(t *testing.T) {
	url := os.Getenv("SIMPLEDB_DISTRIBUTED_URL")
	if url == "" {
		t.Skip("distributed Router not set")
	}
	c, err := NewClient(Config{URL: url, Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) *QueryResult {
		r, err := c.Query(context.Background(), sql, nil, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	query("DROP TABLE IF EXISTS go_watermarks")
	query("CREATE TABLE go_watermarks (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3")
	w := query("INSERT INTO go_watermarks VALUES (17)")
	query("SELECT 7")
	r := query("SELECT id FROM go_watermarks")
	query("SELECT 8")
	if len(r.Rows) != 1 || c.LastGlobalTS() < w.LSN || c.LastLSN() >= w.LSN {
		t.Fatalf("mixed watermarks: local %d, global %d, write %d", c.LastLSN(), c.LastGlobalTS(), w.LSN)
	}
	query("DROP TABLE go_watermarks")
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
		{"/*!50000*/ INSERT INTO t VALUES (1)", true},
		{"/*!50000 */ SELECT 1", false},
		{"@@@ unknown", true},
		{"   /* only comment */ ", false},
	}
	for _, tc := range cases {
		if got := looksLikeWrite(tc.sql); got != tc.want {
			t.Fatalf("looksLikeWrite(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestV17Int64FidelityTimeEnvelopeAndCancelledCtxRollback(t *testing.T) {
	var rollbackCalled atomic.Int32
	var capturedBody string
	const bigID int64 = 9007199254740993 // 2^53 + 1 (corrupted if decoded as float64)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/query":
			b := make([]byte, 4096)
			n, _ := r.Body.Read(b)
			capturedBody = string(b[:n])
			_, _ = w.Write([]byte(`{"columns":[{"name":"id","type":"BIGINT"},{"name":"ratio","type":"DOUBLE"}],"rows":[[9007199254740993,1.5]],"rows_affected":0,"lsn":5,"node_role":"primary","execution_ms":0.1}`))
		case "/v1/tx/begin":
			_, _ = w.Write([]byte(`{"tx_id":"tx-cancel","read_lsn":5,"expires_in_secs":30,"node_role":"primary"}`))
		case "/v1/tx/rollback":
			rollbackCalled.Add(1)
			_, _ = w.Write([]byte(`{"rolled_back":true}`))
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{URL: srv.URL, DisableRetries: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ts := time.Date(2026, 5, 1, 10, 20, 30, 0, time.UTC)
	res, err := c.Query(context.Background(), "SELECT id, ratio FROM t WHERE ts = ?", []any{ts}, nil)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	gotID, ok := res.Rows[0][0].(int64)
	if !ok || gotID != bigID {
		t.Fatalf("expected exact int64 %d, got %T (%v)", bigID, res.Rows[0][0], res.Rows[0][0])
	}
	gotFloat, ok := res.Rows[0][1].(float64)
	if !ok || gotFloat != 1.5 {
		t.Fatalf("expected float64 1.5, got %T (%v)", res.Rows[0][1], res.Rows[0][1])
	}
	if want := `"$smdb_timestamp":"2026-05-01 10:20:30"`; len(capturedBody) == 0 || !containsStr(capturedBody, want) {
		t.Fatalf("expected typed timestamp envelope %s in body, got: %s", want, capturedBody)
	}

	// WithTransaction MUST still send rollback on server even if caller ctx was cancelled inside fn!
	ctx, cancel := context.WithCancel(context.Background())
	_, err = c.WithTransaction(ctx, nil, func(tx *Tx) error {
		cancel()
		return ctx.Err()
	})
	if err == nil {
		t.Fatalf("expected cancelled context error")
	}
	if got := rollbackCalled.Load(); got != 1 {
		t.Fatalf("expected server rollback call even after ctx cancel, got %d", got)
	}
}

func TestV18TopLevelOnlyEnvelopesAndNilBytes(t *testing.T) {
	ts := time.Date(2026, 5, 1, 10, 20, 30, 0, time.UTC)
	var nilBytes []byte
	payload := map[string]any{
		"sql": "INSERT INTO docs VALUES (?, ?, ?, ?)",
		"params": []any{
			nilBytes,
			[]byte{0xde, 0xad},
			ts,
			map[string]any{
				"createdAt": ts,
				"raw":       []byte{0xca, 0xfe},
				"empty":     nilBytes,
				"list":      []any{ts, []byte{0x01}},
			},
		},
	}
	norm := normalizePayload(payload).(map[string]any)
	params := norm["params"].([]any)
	if params[0] != nil {
		t.Fatalf("expected nil []byte top-level param to become nil (JSON null), got %#v", params[0])
	}
	hexEnv, ok := params[1].(map[string]string)
	if !ok || hexEnv["$smdb_hex"] != "dead" {
		t.Fatalf("expected top-level []byte to use $smdb_hex envelope, got %#v", params[1])
	}
	tsEnv, ok := params[2].(map[string]string)
	if !ok || tsEnv["$smdb_timestamp"] != "2026-05-01 10:20:30" {
		t.Fatalf("expected top-level time.Time to use $smdb_timestamp envelope, got %#v", params[2])
	}
	doc := params[3].(map[string]any)
	if _, isStr := doc["createdAt"].(string); !isStr {
		t.Fatalf("expected nested time.Time to encode as plain string (no $smdb_* envelope), got %#v", doc["createdAt"])
	}
	if rawStr, ok := doc["raw"].(string); !ok || rawStr != "cafe" {
		t.Fatalf("expected nested []byte to encode as plain hex string (no $smdb_* envelope), got %#v", doc["raw"])
	}
	if doc["empty"] != nil {
		t.Fatalf("expected nested nil []byte to encode as nil, got %#v", doc["empty"])
	}
	list := doc["list"].([]any)
	if _, isStr := list[0].(string); !isStr {
		t.Fatalf("expected nested slice time.Time to be plain string, got %#v", list[0])
	}
}

func TestV19Uint64JSONFidelityAndCommitCancelAmbiguity(t *testing.T) {
	// 1. normalizeJSONValue preserves u64::MAX (uint64) and >u64::MAX (json.Number) without lossy float64 rounding
	raw := []byte(`{"u64":18446744073709551615,"huge":123456789012345678901234567890,"i64":-9223372036854775808,"flt":1.5}`)
	var parsed map[string]any
	if err := decodeJSONWithNumbers(raw, &parsed); err != nil {
		t.Fatalf("decodeJSONWithNumbers: %v", err)
	}
	norm := normalizeJSONValue(parsed).(map[string]any)
	if u, ok := norm["u64"].(uint64); !ok || u != ^uint64(0) {
		t.Fatalf("expected exact uint64 max, got %T %v", norm["u64"], norm["u64"])
	}
	if jn, ok := norm["huge"].(json.Number); !ok || jn.String() != "123456789012345678901234567890" {
		t.Fatalf("expected exact json.Number for >uint64 integer, got %T %v", norm["huge"], norm["huge"])
	}
	if i, ok := norm["i64"].(int64); !ok || i != -9223372036854775808 {
		t.Fatalf("expected exact int64 min, got %T %v", norm["i64"], norm["i64"])
	}
	if f, ok := norm["flt"].(float64); !ok || f != 1.5 {
		t.Fatalf("expected float64 1.5, got %T %v", norm["flt"], norm["flt"])
	}

	// 2. Tx.Commit cancelled during retry backoff after ambiguous 503 marks t.closed=true so WithTransaction does NOT send Rollback!
	var commitHits, rollbackHits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/tx/begin":
			_, _ = w.Write([]byte(`{"tx_id":"tx-v19-cancel","read_lsn":1,"expires_in_secs":30}`))
		case "/v1/tx/commit":
			atomic.AddInt32(&commitHits, 1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":1105,"sql_state":"HY000","message":"overloaded","retryable":true}}`))
		case "/v1/tx/rollback":
			atomic.AddInt32(&rollbackHits, 1)
			_, _ = w.Write([]byte(`{"rolled_back":true}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli, err := NewClient(Config{URL: srv.URL, MaxRetries: 3, BaseBackoff: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	_, err = cli.WithTransaction(ctx, nil, func(tx *Tx) error { return nil })
	if err == nil {
		t.Fatalf("expected error on ambiguous 503 commit cancelled during backoff")
	}
	if atomic.LoadInt32(&commitHits) != 1 {
		t.Fatalf("expected 1 commit attempt before cancel, got %d", commitHits)
	}
	if atomic.LoadInt32(&rollbackHits) != 0 {
		t.Fatalf("ambiguous commit cancelled during backoff MUST NOT send rollback; got %d rollbacks", rollbackHits)
	}
}

func TestV20QueryStreamOver16MiBLine(t *testing.T) {
	// Construct an NDJSON row exceeding 17 MiB (above old 16 MiB bufio.Scanner limit) plus a final row with no trailing newline.
	const bigLen = 17*1024*1024 + 128
	bigStr := make([]byte, bigLen)
	for i := range bigStr {
		bigStr[i] = 'a'
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte(`{"columns":[{"name":"id","type":"INT"},{"name":"payload","type":"TEXT"}],"lsn":42,"node_role":"primary"}` + "\n"))
		_, _ = w.Write([]byte(`[1,"`))
		_, _ = w.Write(bigStr)
		_, _ = w.Write([]byte("\"]\n[2,\"tail-no-newline\"]"))
	}))
	defer srv.Close()

	cli, err := NewClient(Config{URL: srv.URL, DisableRetries: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	var rows [][]any
	hdr, err := cli.QueryStream(context.Background(), "SELECT id, payload FROM big_rows", nil, nil, func(row []any) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		t.Fatalf("QueryStream failed on >16 MiB line: %v", err)
	}
	if hdr == nil || hdr.LSN != 42 {
		t.Fatalf("unexpected header: %#v", hdr)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 streamed rows, got %d", len(rows))
	}
	s0, ok := rows[0][1].(string)
	if !ok || len(s0) != bigLen {
		t.Fatalf("expected row 0 string len %d, got ok=%v len=%d", bigLen, ok, len(s0))
	}
	if s1, ok := rows[1][1].(string); !ok || s1 != "tail-no-newline" {
		t.Fatalf("expected trailing row without newline, got %#v", rows[1])
	}
}

func TestSentinelJSONParamWrapping(t *testing.T) {
	ts := time.Date(2026, 5, 1, 10, 20, 30, 0, time.UTC)
	cases := []struct {
		name string
		in   any
		want string
	}{
		{
			name: "smdb_hex_map_any",
			in:   map[string]any{"$smdb_hex": "deadbeef"},
			want: `{"$smdb_json":{"$smdb_hex":"deadbeef"}}`,
		},
		{
			name: "smdb_decimal_map_any",
			in:   map[string]any{"$smdb_decimal": "123"},
			want: `{"$smdb_json":{"$smdb_decimal":"123"}}`,
		},
		{
			name: "smdb_json_nested_map_any",
			in:   map[string]any{"$smdb_json": map[string]any{"k": "v"}},
			want: `{"$smdb_json":{"$smdb_json":{"k":"v"}}}`,
		},
		{
			name: "smdb_hex_map_string",
			in:   map[string]string{"$smdb_hex": "deadbeef"},
			want: `{"$smdb_json":{"$smdb_hex":"deadbeef"}}`,
		},
		{
			name: "smdb_date_raw_message",
			in:   json.RawMessage(`{"$smdb_date":"2026-05-01"}`),
			want: `{"$smdb_json":{"$smdb_date":"2026-05-01"}}`,
		},
		{
			name: "normal_single_key_map_unchanged",
			in:   map[string]any{"a": 1},
			want: `{"a":1}`,
		},
		{
			name: "explicit_bytes_not_double_wrapped",
			in:   []byte{0xde, 0xad, 0xbe, 0xef},
			want: `{"$smdb_hex":"deadbeef"}`,
		},
		{
			name: "explicit_time_not_double_wrapped",
			in:   ts,
			want: `{"$smdb_timestamp":"2026-05-01 10:20:30"}`,
		},
	}

	for _, tc := range cases {
		raw, err := json.Marshal(normalizeParam(tc.in))
		if err != nil {
			t.Fatalf("%s: json.Marshal failed: %v", tc.name, err)
		}
		if got := string(raw); got != tc.want {
			t.Fatalf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}

	// Verify end-to-end payload normalization used by Query/QueryBatch/TxBatch/QueryStream.
	payload := map[string]any{
		"sql": "INSERT INTO docs VALUES (?, ?, ?)",
		"params": []any{
			map[string]any{"$smdb_hex": "deadbeef"},
			map[string]any{"$smdb_decimal": "123"},
			map[string]any{"$smdb_json": map[string]any{"k": "v"}},
		},
	}
	wire, err := json.Marshal(normalizePayload(payload))
	if err != nil {
		t.Fatalf("json.Marshal(normalizePayload): %v", err)
	}
	wantParams := `[{"$smdb_json":{"$smdb_hex":"deadbeef"}},{"$smdb_json":{"$smdb_decimal":"123"}},{"$smdb_json":{"$smdb_json":{"k":"v"}}}]`
	if !containsStr(string(wire), wantParams) {
		t.Fatalf("expected wire payload to contain %s, got %s", wantParams, string(wire))
	}
}

func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexStr(s, sub) >= 0)
}

func indexStr(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
