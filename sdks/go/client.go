package simpledb

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Wire-format enums (snake_case matching SimpleDB HTTP/2 JSON protocol).
type Durability string

const (
	DurabilitySync  Durability = "sync"
	DurabilityAsync Durability = "async"
)

type ReadPreference string

const (
	ReadPrefAuto          ReadPreference = "auto"
	ReadPrefPrimary       ReadPreference = "primary"
	ReadPrefReplica       ReadPreference = "replica"
	ReadPrefReplicaPrefer ReadPreference = "replica_prefer"
)

type IsolationLevel string

const (
	IsolationReadCommitted  IsolationLevel = "read_committed"
	IsolationRepeatableRead IsolationLevel = "repeatable_read"
	IsolationStrictSnapshot IsolationLevel = "strict_snapshot"
)

type Config struct {
	URL            string
	Tenant         string
	Database       string
	APIKey         string
	AdminToken     string
	Durability     Durability
	ReadPreference ReadPreference
	Timeout        time.Duration
	MaxRetries     int
	DisableRetries bool
	BaseBackoff    time.Duration
	CACertPath     string
	ClientCertPath string
	ClientKeyPath  string
	HTTPClient     *http.Client
}

type ColumnMeta struct {
	Name     string `json:"name"`
	DataType any    `json:"type"`
}

func (c *ColumnMeta) UnmarshalJSON(data []byte) error {
	var raw struct {
		Name     string `json:"name"`
		Type     any    `json:"type"`
		DataType any    `json:"data_type"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	c.Name = raw.Name
	if raw.Type != nil {
		c.DataType = raw.Type
	} else {
		c.DataType = raw.DataType
	}
	return nil
}

type Statement struct {
	SQL    string `json:"sql"`
	Params []any  `json:"params,omitempty"`
}

type QueryOptions struct {
	Database       string
	Durability     Durability
	ReadPreference ReadPreference
	MinLSN         *uint64
	AsOfLSN        *uint64
	IdempotencyKey string
	AsyncDDL       bool
	Traceparent    string
}

type TxOptions struct {
	Isolation  IsolationLevel `json:"isolation,omitempty"`
	ReadOnly   bool           `json:"read_only,omitempty"`
	Durability Durability     `json:"-"`
}

type QueryResult struct {
	Columns      []ColumnMeta  `json:"columns"`
	Rows         [][]any       `json:"rows"`
	RowsAffected uint64        `json:"rows_affected"`
	LastInsertID *uint64       `json:"last_insert_id"`
	LSN          uint64        `json:"lsn"`
	NodeRole     string        `json:"node_role"`
	ExecutionMs  float64       `json:"execution_ms"`
	NewDatabase  string        `json:"new_database,omitempty"`
	Results      []QueryResult `json:"results,omitempty"`
	TraceID      string        `json:"-"`
}

type QueryBatchResult struct {
	Results    []QueryResult `json:"results"`
	LSN        uint64        `json:"lsn"`
	NodeRole   string        `json:"node_role"`
	DurationMs float64       `json:"duration_ms"`
}

type BatchTxResult struct {
	Results    []QueryResult `json:"results"`
	CommitLSN  uint64        `json:"commit_lsn"`
	DurationMs float64       `json:"duration_ms"`
}

type StreamHeader struct {
	Columns      []ColumnMeta `json:"columns"`
	LSN          uint64       `json:"lsn"`
	NodeRole     string       `json:"node_role"`
	RowsAffected uint64       `json:"rows_affected"`
}

type Error struct {
	HTTPStatus     int
	Code           int    `json:"code"`
	SQLState       string `json:"sql_state"`
	Message        string `json:"message"`
	Retryable      bool   `json:"retryable"`
	StatementIndex int    `json:"statement_index,omitempty"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("simpledb error (HTTP %d, code=%d, sql_state=%s, retryable=%v): %s",
		e.HTTPStatus, e.Code, e.SQLState, e.Retryable, e.Message)
}

type Client struct {
	binding      *generationBinding
	baseURL      string
	cfg          Config
	httpClient   *http.Client
	streamClient *http.Client
	lastLSN      atomic.Uint64
	lastGlobalTS atomic.Uint64
}

func NewClient(cfg Config) (*Client, error) {
	if cfg.URL == "" {
		return nil, errors.New("simpledb: Config.URL is required")
	}
	if cfg.Tenant == "" {
		cfg.Tenant = "default"
	}
	if cfg.Database == "" {
		cfg.Database = "default"
	}
	if cfg.Durability == "" {
		cfg.Durability = DurabilitySync
	}
	if cfg.ReadPreference == "" {
		cfg.ReadPreference = ReadPrefAuto
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.DisableRetries || cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	} else if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	if cfg.BaseBackoff == 0 {
		cfg.BaseBackoff = 50 * time.Millisecond
	}

	hc := cfg.HTTPClient
	var streamHC *http.Client
	if hc == nil {
		tr := &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
		}
		if cfg.CACertPath != "" || cfg.ClientCertPath != "" || cfg.ClientKeyPath != "" {
			if (cfg.ClientCertPath == "") != (cfg.ClientKeyPath == "") {
				return nil, errors.New("simpledb: both ClientCertPath and ClientKeyPath must be provided for mTLS")
			}
			tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
			if cfg.CACertPath != "" {
				pemBytes, err := os.ReadFile(cfg.CACertPath)
				if err != nil {
					return nil, fmt.Errorf("simpledb: read CA cert: %w", err)
				}
				pool := x509.NewCertPool()
				if !pool.AppendCertsFromPEM(pemBytes) {
					return nil, errors.New("simpledb: failed to parse CA certificate PEM")
				}
				tlsCfg.RootCAs = pool
			}
			if cfg.ClientCertPath != "" && cfg.ClientKeyPath != "" {
				cert, err := tls.LoadX509KeyPair(cfg.ClientCertPath, cfg.ClientKeyPath)
				if err != nil {
					return nil, fmt.Errorf("simpledb: load client keypair: %w", err)
				}
				tlsCfg.Certificates = []tls.Certificate{cert}
			}
			tr.TLSClientConfig = tlsCfg
		}
		hc = &http.Client{Transport: tr, Timeout: cfg.Timeout}
		// Stream client shares the same pooled HTTP/2+mTLS transport without fixed total Timeout (governed by ctx).
		streamHC = &http.Client{Transport: tr}
	} else {
		sc := *hc
		sc.Timeout = 0
		streamHC = &sc
	}

	client := *hc
	client.CheckRedirect = noRedirect
	streamHC.CheckRedirect = noRedirect
	return &Client{
		binding:      newBinding(),
		baseURL:      strings.TrimRight(cfg.URL, "/"),
		cfg:          cfg,
		httpClient:   &client,
		streamClient: streamHC,
	}, nil
}

func (c *Client) LastLSN() uint64 { return c.lastLSN.Load() }

func (c *Client) LastGlobalTS() uint64  { return c.lastGlobalTS.Load() }
func (c *Client) observeLSN(lsn uint64) { observeMax(&c.lastLSN, lsn) }
func observeMax(counter *atomic.Uint64, lsn uint64) {
	for {
		cur := counter.Load()
		if lsn <= cur {
			return
		}
		if counter.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

func (c *Client) observeBodyLSN(h http.Header, value uint64) {
	c.binding.mu.Lock()
	defer c.binding.mu.Unlock()
	if c.binding.lifetime.Err() != nil {
		return
	}
	if h.Get("X-DB-Global-Ts") == "" && h.Get("X-DB-Catalog-Version") == "" {
		c.observeLSN(value)
	}
}

func stripLeadingSQLNoise(sql string) string {
	s := sql
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "--") && (len(s) == 2 || s[2] <= ' ') {
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = s[idx+1:]
			} else {
				return ""
			}
		} else if strings.HasPrefix(s, "#") {
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = s[idx+1:]
			} else {
				return ""
			}
		} else if strings.HasPrefix(s, "/*!") {
			i := 3
			for i < len(s) && i < 9 && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			s = s[i:]
		} else if strings.HasPrefix(s, "/*") {
			if idx := strings.Index(s[2:], "*/"); idx >= 0 {
				s = s[idx+4:]
			} else {
				return ""
			}
		} else if strings.HasPrefix(s, "*/") {
			s = s[2:]
		} else if strings.HasPrefix(s, "(") {
			s = s[1:]
		} else {
			return s
		}
	}
}

func looksLikeWrite(sql string) bool {
	trimmed := stripLeadingSQLNoise(sql)
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return false
	}
	firstTok := fields[0]
	end := 0
	for end < len(firstTok) && ((firstTok[end] >= 'a' && firstTok[end] <= 'z') || (firstTok[end] >= 'A' && firstTok[end] <= 'Z') || (firstTok[end] >= '0' && firstTok[end] <= '9') || firstTok[end] == '_') {
		end++
	}
	first := strings.ToUpper(firstTok[:end])
	switch first {
	case "SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN":
		u := strings.ToUpper(strings.Join(fields, " "))
		return strings.Contains(u, "FOR UPDATE") || strings.Contains(u, "FOR SHARE") || strings.Contains(u, "LOCK IN SHARE MODE")
	case "WITH":
		u := strings.ToUpper(strings.Join(fields, " "))
		return strings.Contains(u, "INSERT") || strings.Contains(u, "UPDATE") || strings.Contains(u, "DELETE") || strings.Contains(u, "REPLACE") ||
			strings.Contains(u, "FOR UPDATE") || strings.Contains(u, "FOR SHARE") || strings.Contains(u, "LOCK IN SHARE MODE")
	default:
		return true
	}
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (c *Client) applyHeaders(req *http.Request, db string, dur Durability, rp ReadPreference, minLSN *uint64, asOfLSN *uint64, idem string, asyncDDL bool, traceparent string, txID string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-DB-Tenant", c.cfg.Tenant)
	if db == "" {
		db = c.cfg.Database
	}
	req.Header.Set("X-DB-Database", db)
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	if dur == "" {
		dur = c.cfg.Durability
	}
	req.Header.Set("X-DB-Durability", string(dur))
	if txID != "" {
		req.Header.Set("X-Tx-Id", txID)
		rp = ReadPrefPrimary
	}
	if rp == "" {
		rp = c.cfg.ReadPreference
	}
	req.Header.Set("X-DB-Read-Preference", string(rp))
	if minLSN != nil && *minLSN > 0 {
		req.Header.Set("X-DB-Min-LSN", strconv.FormatUint(*minLSN, 10))
	} else if asOfLSN == nil {
		if cur := c.lastLSN.Load(); cur > 0 {
			req.Header.Set("X-DB-Min-LSN", strconv.FormatUint(cur, 10))
		}
	}
	if asOfLSN != nil {
		req.Header.Set("X-DB-As-Of-LSN", strconv.FormatUint(*asOfLSN, 10))
	} else if ts := c.LastGlobalTS(); ts > 0 {
		req.Header.Set("X-DB-Min-Global-Ts", strconv.FormatUint(ts, 10))
	}
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}
	if asyncDDL {
		req.Header.Set("X-DB-Async-DDL", "true")
	}
	if traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
}

func (c *Client) doJSON(ctx context.Context, method, path string, payload any, opts *QueryOptions, idem string, allowRetry bool) ([]byte, http.Header, error) {
	return c.doJSONWithTx(ctx, method, path, payload, opts, idem, "", allowRetry)
}

func normalizeNestedJSON(v any) any {
	switch x := v.(type) {
	case []byte:
		if x == nil {
			return nil
		}
		return hex.EncodeToString(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case *time.Time:
		if x == nil {
			return nil
		}
		return x.UTC().Format(time.RFC3339Nano)
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeNestedJSON(item)
		}
		return out
	case map[string]any:
		if x == nil {
			return nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeNestedJSON(val)
		}
		return out
	default:
		return v
	}
}

func isSingleSentinelKey(k string) bool {
	return strings.HasPrefix(k, "$smdb_")
}

func hasSingleSentinelJSONKey(raw []byte) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return false
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &m); err != nil || len(m) != 1 {
		return false
	}
	for k := range m {
		return isSingleSentinelKey(k)
	}
	return false
}

func normalizeParam(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		if x == nil {
			return nil
		}
		return map[string]string{"$smdb_hex": hex.EncodeToString(x)}
	case time.Time:
		return map[string]string{"$smdb_timestamp": x.UTC().Format("2006-01-02 15:04:05.999999")}
	case *time.Time:
		if x == nil {
			return nil
		}
		return map[string]string{"$smdb_timestamp": x.UTC().Format("2006-01-02 15:04:05.999999")}
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return v
	case []any:
		return normalizeNestedJSON(x)
	case map[string]any:
		if x == nil {
			return nil
		}
		norm := normalizeNestedJSON(x)
		if len(x) == 1 {
			for k := range x {
				if isSingleSentinelKey(k) {
					return map[string]any{"$smdb_json": norm}
				}
			}
		}
		return norm
	case map[string]string:
		if x == nil {
			return nil
		}
		if len(x) == 1 {
			for k := range x {
				if isSingleSentinelKey(k) {
					return map[string]any{"$smdb_json": x}
				}
			}
		}
		return x
	case json.RawMessage:
		if hasSingleSentinelJSONKey(x) {
			return map[string]any{"$smdb_json": x}
		}
		return x
	case *json.RawMessage:
		if x != nil && hasSingleSentinelJSONKey(*x) {
			return map[string]any{"$smdb_json": *x}
		}
		return x
	default:
		rv := reflect.ValueOf(v)
		for rv.Kind() == reflect.Ptr {
			if rv.IsNil() {
				return v
			}
			rv = rv.Elem()
		}
		switch rv.Kind() {
		case reflect.Map:
			if rv.IsNil() {
				return v
			}
			if rv.Len() == 1 && rv.Type().Key().Kind() == reflect.String {
				if isSingleSentinelKey(rv.MapKeys()[0].String()) {
					return map[string]any{"$smdb_json": v}
				}
			}
		case reflect.Struct:
			if b, err := json.Marshal(v); err == nil && hasSingleSentinelJSONKey(b) {
				return map[string]any{"$smdb_json": json.RawMessage(b)}
			}
		}
		return v
	}
}

func normalizeParams(params []any) []any {
	if params == nil {
		return []any{}
	}
	out := make([]any, len(params))
	for i, item := range params {
		out[i] = normalizeParam(item)
	}
	return out
}

func normalizePayload(v any) any {
	switch x := v.(type) {
	case []Statement:
		out := make([]map[string]any, len(x))
		for i, st := range x {
			out[i] = map[string]any{"sql": st.SQL, "params": normalizeParams(st.Params)}
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			if k == "params" {
				if ps, ok := val.([]any); ok {
					out[k] = normalizeParams(ps)
					continue
				}
			}
			if k == "queries" || k == "statements" {
				if sts, ok := val.([]Statement); ok {
					out[k] = normalizePayload(sts)
					continue
				}
			}
			out[k] = val
		}
		return out
	default:
		return normalizeParam(v)
	}
}

func (c *Client) doJSONWithTx(ctx context.Context, method, path string, payload any, opts *QueryOptions, idem string, txID string, allowRetry bool) ([]byte, http.Header, error) {
	ctx, cancel := c.sessionContext(ctx)
	defer cancel()
	var bodyBytes []byte
	var err error
	if payload != nil {
		bodyBytes, err = json.Marshal(normalizePayload(payload))
		if err != nil {
			return nil, nil, err
		}
	}
	maxAttempts := 1
	if allowRetry {
		maxAttempts = c.cfg.MaxRetries + 1
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			shift := attempt - 1
			if shift > 10 {
				shift = 10
			}
			backoff := c.cfg.BaseBackoff * time.Duration(1<<shift)
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-time.After(backoff):
			}
		}
		if attempt > 0 {
			if err := c.verifyRetry(ctx, idem); err != nil {
				return nil, nil, err
			}
		}
		var reader io.Reader
		if bodyBytes != nil {
			reader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
		if err != nil {
			return nil, nil, err
		}
		var db string
		var dur Durability
		var rp ReadPreference
		var minLSN, asOfLSN *uint64
		var asyncDDL bool
		var tp string
		if opts != nil {
			db, dur, rp, minLSN, asOfLSN, asyncDDL, tp = opts.Database, opts.Durability, opts.ReadPreference, opts.MinLSN, opts.AsOfLSN, opts.AsyncDDL, opts.Traceparent
		}
		c.applyHeaders(req, db, dur, rp, minLSN, asOfLSN, idem, asyncDDL, tp, txID)

		if path == receiptPath {
			req.Header.Del("X-DB-Min-LSN")
			req.Header.Del("X-DB-Min-Global-Ts")
		}
		resp, err := c.send(c.httpClient, req, idem)
		if err != nil {
			if errors.Is(err, ErrGenerationMismatch) {
				return nil, nil, err
			}
			lastErr = err
			if attempt+1 < maxAttempts {
				continue
			}
			return nil, nil, err
		}
		raw, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err := c.checkResponse(resp.StatusCode, raw, idem); err != nil {
			return nil, nil, err
		}
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if path != receiptPath {
			if err := c.observeHeaders(resp.Header, idem); err != nil {
				return nil, nil, err
			}
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return raw, resp.Header, nil
		}
		apiErr := parseAPIError(resp.StatusCode, raw)
		lastErr = apiErr
		if !apiErr.Retryable || attempt+1 >= maxAttempts {
			return nil, resp.Header, apiErr
		}
	}
	return nil, nil, lastErr
}

func parseAPIError(status int, body []byte) *Error {
	var env struct {
		Error *Error `json:"error"`
	}
	if json.Unmarshal(body, &env) == nil && env.Error != nil {
		env.Error.HTTPStatus = status
		return env.Error
	}
	return &Error{
		HTTPStatus: status,
		Code:       status,
		SQLState:   "HY000",
		Message:    strings.TrimSpace(string(body)),
		Retryable:  status == 429 || status == 502 || status == 503 || status == 504,
	}
}

func (c *Client) Health(ctx context.Context) (map[string]any, error) {
	raw, _, err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, nil, "", true)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) Query(ctx context.Context, sql string, params []any, opts *QueryOptions) (*QueryResult, error) {
	return c.queryInternal(ctx, sql, params, "", opts)
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := x.Int64(); err == nil {
				return i
			}
			if u, err := strconv.ParseUint(s, 10, 64); err == nil {
				return u
			}
			return x
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return s
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONValue(item)
		}
		return x
	case map[string]any:
		for k, val := range x {
			x[k] = normalizeJSONValue(val)
		}
		return x
	default:
		return v
	}
}

func decodeJSONWithNumbers(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(dst)
}

func normalizeRows(rows [][]any) {
	for i := range rows {
		for j := range rows[i] {
			rows[i][j] = normalizeJSONValue(rows[i][j])
		}
	}
}

func (c *Client) queryInternal(ctx context.Context, sql string, params []any, txID string, opts *QueryOptions) (*QueryResult, error) {
	if params == nil {
		params = []any{}
	}
	body := map[string]any{
		"sql":    sql,
		"params": params,
	}
	if txID != "" {
		body["tx_id"] = txID
	}
	if opts != nil && opts.AsOfLSN != nil {
		body["as_of_lsn"] = *opts.AsOfLSN
	}
	idem := ""
	if opts != nil && opts.IdempotencyKey != "" {
		idem = opts.IdempotencyKey
	} else if txID == "" && (strings.Contains(sql, ";") || looksLikeWrite(sql)) {
		idem = newUUIDv4()
	}
	allowRetry := txID == ""
	raw, hdr, err := c.doJSONWithTx(ctx, http.MethodPost, "/v1/query", body, opts, idem, txID, allowRetry)
	if err != nil {
		return nil, err
	}
	var out QueryResult
	if err := decodeJSONWithNumbers(raw, &out); err != nil {
		return nil, err
	}
	normalizeRows(out.Rows)
	out.TraceID = hdr.Get("X-DB-Trace-Id")
	for i := range out.Results {
		normalizeRows(out.Results[i].Rows)
		out.Results[i].TraceID = out.TraceID
	}
	c.observeBodyLSN(hdr, out.LSN)
	return &out, nil
}

func (c *Client) QueryBatch(ctx context.Context, queries []Statement, opts *QueryOptions) (*QueryBatchResult, error) {
	body := map[string]any{"queries": queries}
	if opts != nil && opts.AsOfLSN != nil {
		body["as_of_lsn"] = *opts.AsOfLSN
	}
	hasWrite := false
	for _, q := range queries {
		if looksLikeWrite(q.SQL) {
			hasWrite = true
			break
		}
	}
	raw, hdr, err := c.doJSON(ctx, http.MethodPost, "/v1/query/batch", body, opts, "", !hasWrite)
	if err != nil {
		return nil, err
	}
	var out QueryBatchResult
	if err := decodeJSONWithNumbers(raw, &out); err != nil {
		return nil, err
	}
	for i := range out.Results {
		normalizeRows(out.Results[i].Rows)
	}
	c.observeBodyLSN(hdr, out.LSN)
	return &out, nil
}

func (c *Client) TxBatch(ctx context.Context, statements []Statement, txOpts *TxOptions, opts *QueryOptions) (*BatchTxResult, error) {
	body := map[string]any{"statements": statements}
	var effOpts *QueryOptions
	if opts != nil {
		cp := *opts
		effOpts = &cp
	}
	if txOpts != nil {
		if txOpts.Isolation != "" {
			body["isolation"] = txOpts.Isolation
		}
		if txOpts.Durability != "" {
			body["durability"] = txOpts.Durability
			if effOpts == nil {
				effOpts = &QueryOptions{}
			}
			if effOpts.Durability == "" {
				effOpts.Durability = txOpts.Durability
			}
		}
	}
	idem := newUUIDv4()
	if effOpts != nil && effOpts.IdempotencyKey != "" {
		idem = effOpts.IdempotencyKey
	}
	raw, hdr, err := c.doJSON(ctx, http.MethodPost, "/v1/tx/batch", body, effOpts, idem, true)
	if err != nil {
		return nil, err
	}
	var out BatchTxResult
	if err := decodeJSONWithNumbers(raw, &out); err != nil {
		return nil, err
	}
	for i := range out.Results {
		normalizeRows(out.Results[i].Rows)
	}
	c.observeBodyLSN(hdr, out.CommitLSN)
	return &out, nil
}

// QueryStream executes a query over `/v1/query/stream` and streams NDJSON rows to `onRow`.
func (c *Client) QueryStream(ctx context.Context, sql string, params []any, opts *QueryOptions, onRow func(row []any) error) (*StreamHeader, error) {
	ctx, cancel := c.sessionContext(ctx)
	defer cancel()
	if params == nil {
		params = []any{}
	}
	payload := map[string]any{"sql": sql, "params": params}
	if opts != nil && opts.AsOfLSN != nil {
		payload["as_of_lsn"] = *opts.AsOfLSN
	}
	bodyBytes, err := json.Marshal(normalizePayload(payload))
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/query/stream", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	var db string
	var dur Durability
	var rp ReadPreference
	var minLSN, asOfLSN *uint64
	var tp string
	if opts != nil {
		db, dur, rp, minLSN, asOfLSN, tp = opts.Database, opts.Durability, opts.ReadPreference, opts.MinLSN, opts.AsOfLSN, opts.Traceparent
	}
	c.applyHeaders(req, db, dur, rp, minLSN, asOfLSN, "", false, tp, "")

	resp, err := c.send(c.streamClient, req, "")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(resp.Body)
		if e := c.checkResponse(resp.StatusCode, raw, ""); e != nil {
			return nil, e
		}
		return nil, parseAPIError(resp.StatusCode, raw)
	}

	reader := bufio.NewReaderSize(resp.Body, 64*1024)
	readLine := func() ([]byte, error) {
		for {
			if e := c.ensureCurrent(""); e != nil {
				return nil, e
			}
			raw, err := reader.ReadBytes('\n')
			if e := c.ensureCurrent(""); e != nil {
				return nil, e
			}
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, err
			}
			line := bytes.TrimSpace(raw)
			if len(line) > 0 {
				return line, nil
			}
			if errors.Is(err, io.EOF) {
				return nil, io.EOF
			}
		}
	}
	hdrLine, err := readLine()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("simpledb: empty NDJSON stream")
		}
		return nil, err
	}
	var hdr StreamHeader
	if err := json.Unmarshal(hdrLine, &hdr); err != nil {
		return nil, err
	}
	if err := c.observeHeaders(resp.Header, ""); err != nil {
		return nil, err
	}
	c.observeBodyLSN(resp.Header, hdr.LSN)
	for {
		line, err := readLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return &hdr, nil
			}
			return &hdr, err
		}
		var row []any
		if err := decodeJSONWithNumbers(line, &row); err != nil {
			return &hdr, err
		}
		for i := range row {
			row[i] = normalizeJSONValue(row[i])
		}
		if e := c.ensureCurrent(""); e != nil {
			return &hdr, e
		}
		if err := onRow(row); err != nil {
			return &hdr, err
		}
	}
}
