package simpledb

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestNativeGeneration(t *testing.T) {
	url := os.Getenv("SIMPLEDB_TEST_NATIVE_URL")
	if url == "" {
		t.Skip("run via sdks/native_contract.py")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	connect := func() *Client {
		c, err := NewNativeClient(ctx, Config{URL: url})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	old := connect()
	first, _ := old.ClusterIdentity()
	for _, sql := range []string{"SELECT 1", "SELECT check_floor"} {
		if _, err := old.Query(ctx, sql, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := old.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	delayed := make(chan error, 1)
	go func() { _, e := old.Query(ctx, "SELECT delayed", nil, nil); delayed <- e }()
	if _, err := old.Query(ctx, "SELECT barrier", nil, nil); err != nil {
		t.Fatal(err)
	}
	rows := 0
	var pending *GenerationMismatch
	_, err = old.QueryStream(ctx, "SELECT 1", nil, nil, func(_ []any) error {
		rows++
		_, e := tx.Commit(ctx)
		if !errors.As(e, &pending) || pending.Source != first || pending.IdempotencyKey == "" {
			t.Fatalf("ambiguous commit lost its identity: %v", e)
		}
		return nil
	})
	if !errors.Is(err, ErrGenerationMismatch) || rows != 1 {
		t.Fatal(rows, err)
	}
	_ = tx.Rollback(ctx)
	if _, e := old.Query(ctx, "SELECT forbidden", nil, nil); !errors.Is(e, ErrGenerationMismatch) {
		t.Fatal(e)
	}
	fresh := connect()
	if e := <-delayed; !errors.Is(e, ErrGenerationMismatch) {
		t.Fatal(e)
	}
	const high = 471234935382867969
	receipt, e := fresh.LookupReceipt(ctx, first, "tx_commit", pending.IdempotencyKey, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if e != nil || receipt.SourceLSN != high || fresh.LastLSN() != 0 {
		t.Fatal(receipt, e)
	}
	if _, e = fresh.Query(ctx, "SELECT fresh", nil, nil); e != nil || fresh.LastLSN() != 7 || old.LastLSN() != high {
		t.Fatal(e, old.LastLSN(), fresh.LastLSN())
	}
}

func TestRealRestore(t *testing.T) {
	env := func(name string) string { return os.Getenv("SIMPLEDB_DR_" + name) }
	if env("URL") == "" {
		t.Skip("run via native_restore.py --clients")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	connect := func() *Client {
		c, e := NewNativeClient(ctx, Config{URL: env("URL")})
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	old := connect()
	source, _ := old.ClusterIdentity()
	if _, err := old.Query(ctx, "SELECT k FROM t", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(env("READY"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(env("RESUME")); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if _, err := old.Query(ctx, "UPDATE t SET v=0", nil, nil); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatal(err)
	}
	fresh := connect()
	receipt, err := fresh.LookupReceipt(ctx, source, "query", "same", env("DIGEST"))
	if err != nil || strconv.FormatUint(uint64(receipt.SourceLSN), 10) != env("LSN") || fresh.LastLSN() != 0 {
		t.Fatal(receipt, err)
	}
	if _, err := fresh.Query(ctx, "SELECT k FROM t", nil, nil); err != nil {
		t.Fatal(err)
	}
}
