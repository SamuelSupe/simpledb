package simpledb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

type Tx struct {
	client     *Client
	txID       string
	readLSN    uint64
	durability Durability
	closed     bool
}

func (t *Tx) ID() string      { return t.txID }
func (t *Tx) ReadLSN() uint64 { return t.readLSN }

func (c *Client) BeginTx(ctx context.Context, opts *TxOptions) (*Tx, error) {
	body := map[string]any{}
	var dur Durability
	if opts != nil {
		if opts.Isolation != "" {
			body["isolation"] = opts.Isolation
		}
		if opts.ReadOnly {
			body["read_only"] = true
		}
		dur = opts.Durability
	}
	raw, hdr, err := c.doJSON(ctx, http.MethodPost, "/v1/tx/begin", body, nil, "", true)
	if err != nil {
		return nil, err
	}
	var res struct {
		TxID    string `json:"tx_id"`
		ReadLSN uint64 `json:"read_lsn"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	c.observeBodyLSN(hdr, res.ReadLSN)
	return &Tx{client: c, txID: res.TxID, readLSN: res.ReadLSN, durability: dur}, nil
}

func (t *Tx) Query(ctx context.Context, sql string, params []any, opts *QueryOptions) (*QueryResult, error) {
	if t.closed {
		return nil, errors.New("simpledb: transaction already closed")
	}
	return t.client.queryInternal(ctx, sql, params, t.txID, opts)
}

func isValidSavepointName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func (t *Tx) Savepoint(ctx context.Context, name string) error {
	if !isValidSavepointName(name) {
		return errors.New("simpledb: invalid savepoint identifier")
	}
	_, err := t.Query(ctx, "SAVEPOINT "+name, nil, nil)
	return err
}

func (t *Tx) ReleaseSavepoint(ctx context.Context, name string) error {
	if !isValidSavepointName(name) {
		return errors.New("simpledb: invalid savepoint identifier")
	}
	_, err := t.Query(ctx, "RELEASE SAVEPOINT "+name, nil, nil)
	return err
}

func (t *Tx) RollbackToSavepoint(ctx context.Context, name string) error {
	if !isValidSavepointName(name) {
		return errors.New("simpledb: invalid savepoint identifier")
	}
	_, err := t.Query(ctx, "ROLLBACK TO SAVEPOINT "+name, nil, nil)
	return err
}

func (t *Tx) Commit(ctx context.Context) (uint64, error) {
	if t.closed {
		return 0, errors.New("simpledb: transaction already closed")
	}
	body := map[string]any{"tx_id": t.txID}
	var opts *QueryOptions
	if t.durability != "" {
		body["durability"] = t.durability
		opts = &QueryOptions{Durability: t.durability}
	}
	idem := newUUIDv4()
	maxAttempts := t.client.cfg.MaxRetries + 1
	var priorTransportErr error
	var raw []byte
	var headers http.Header
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			shift := attempt - 1
			if shift > 10 {
				shift = 10
			}
			backoff := t.client.cfg.BaseBackoff * time.Duration(1<<shift)
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
			select {
			case <-ctx.Done():
				if priorTransportErr != nil {
					t.closed = true
					return 0, priorTransportErr
				}
				return 0, ctx.Err()
			case <-time.After(backoff):
			}
		}
		if attempt > 0 {
			if err := t.client.verifyRetry(ctx, idem); err != nil {
				t.closed = true
				return 0, err
			}
		}
		b, hdr, err := t.client.doJSONWithTx(ctx, http.MethodPost, "/v1/tx/commit", body, opts, idem, t.txID, false)
		if err == nil {
			t.closed = true
			headers = hdr
			raw = b
			break
		}
		if errors.Is(err, ErrGenerationMismatch) {
			t.closed = true
			return 0, err
		}
		var apiErr *Error
		if errors.As(err, &apiErr) {
			if apiErr.HTTPStatus == 429 && attempt+1 < maxAttempts {
				continue
			}
			if (apiErr.HTTPStatus == 502 || apiErr.HTTPStatus == 503 || apiErr.HTTPStatus == 504) && attempt+1 < maxAttempts {
				priorTransportErr = err
				continue
			}
			if priorTransportErr != nil {
				t.closed = true
				return 0, priorTransportErr
			}
			if apiErr.HTTPStatus == 404 || apiErr.HTTPStatus == 502 || apiErr.HTTPStatus == 503 || apiErr.HTTPStatus == 504 {
				t.closed = true
			}
			return 0, err
		}
		priorTransportErr = err
		if attempt+1 >= maxAttempts {
			t.closed = true
			return 0, err
		}
	}
	var res struct {
		CommitLSN uint64 `json:"commit_lsn"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return 0, err
	}
	t.client.observeBodyLSN(headers, res.CommitLSN)
	return res.CommitLSN, nil
}

func (t *Tx) Rollback(ctx context.Context) error {
	if t.closed {
		return nil
	}
	t.closed = true
	_, _, err := t.client.doJSONWithTx(ctx, http.MethodPost, "/v1/tx/rollback", map[string]any{"tx_id": t.txID}, nil, "", t.txID, false)
	return err
}

// WithTransaction executes `fn` inside an interactive transaction with automatic rollback on error or panic
// and automatic retry on retryable serialization/deadlock conflicts (`retryable: true`).
func (c *Client) WithTransaction(ctx context.Context, opts *TxOptions, fn func(tx *Tx) error) (uint64, error) {
	maxAttempts := c.cfg.MaxRetries + 1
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
				return 0, ctx.Err()
			case <-time.After(backoff):
			}
		}
		tx, err := c.BeginTx(ctx, opts)
		if err != nil {
			return 0, err
		}
		lsn, commitPhase, err := func() (uint64, bool, error) {
			cleanupRollback := func() {
				rbCtx := ctx
				var cancel context.CancelFunc
				if rbCtx == nil || rbCtx.Err() != nil {
					rbCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
				}
				_ = tx.Rollback(rbCtx)
			}
			defer func() {
				if r := recover(); r != nil {
					rbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = tx.Rollback(rbCtx)
					panic(r)
				}
			}()
			if err := fn(tx); err != nil {
				cleanupRollback()
				return 0, false, err
			}
			lsn, err := tx.Commit(ctx)
			if err != nil && !tx.closed {
				cleanupRollback()
			}
			return lsn, true, err
		}()
		if err != nil {
			var se *Error
			if errors.As(err, &se) && se.Retryable && attempt+1 < maxAttempts {
				// Never re-run fn(tx) if Commit failed with an ambiguous error (transport or 502/503/504)
				if commitPhase && (se.HTTPStatus == 0 || se.HTTPStatus == 502 || se.HTTPStatus == 503 || se.HTTPStatus == 504) {
					return 0, err
				}
				lastErr = err
				continue
			}
			return 0, err
		}
		return lsn, nil
	}
	return 0, lastErr
}
