package simpledb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"sync"
)

// ClusterIdentity is scoped to one recovered history.
type ClusterIdentity struct {
	ClusterUUID string `json:"cluster_uuid"`
	Generation  uint64 `json:"generation"`
}

var idPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

const clusterHeader = "X-DB-Cluster-UUID"
const generationHeader = "X-DB-Generation"
const receiptPath = "/v1/recovery/lookup"

var ErrGenerationMismatch = errors.New("simpledb: GENERATION_MISMATCH. Reconnect and verify pending writes")

type GenerationMismatch struct {
	Source         ClusterIdentity
	IdempotencyKey string
}

func (g *GenerationMismatch) Error() string { return ErrGenerationMismatch.Error() }
func (g *GenerationMismatch) Unwrap() error { return ErrGenerationMismatch }

type generationBinding struct {
	id       ClusterIdentity
	lifetime context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
}

func newBinding() *generationBinding {
	ctx, cancel := context.WithCancel(context.Background())
	return &generationBinding{lifetime: ctx, cancel: cancel}
}

func noRedirect(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }

// NewNativeClient discovers and pins the generation before sending application data.
func NewNativeClient(ctx context.Context, cfg Config) (*Client, error) {
	c, err := NewClient(cfg)
	if err != nil {
		return nil, err
	}
	c.binding.id, err = c.discover(ctx)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) ClusterIdentity() (ClusterIdentity, bool) {
	return c.binding.id, c.binding.id.Generation != 0
}

func (c *Client) Retire() {
	c.binding.mu.Lock()
	c.binding.cancel()
	c.binding.mu.Unlock()
	if c.cfg.HTTPClient == nil {
		c.httpClient.CloseIdleConnections()
	}
}

func (c *Client) ensureCurrent(key string) error {
	if c.binding.lifetime.Err() != nil {
		return &GenerationMismatch{c.binding.id, key}
	}
	return nil
}

func (id ClusterIdentity) matches(headers http.Header) bool {
	ids, gens := headers.Values(clusterHeader), headers.Values(generationHeader)
	if id.Generation == 0 {
		return len(ids) == 0 && len(gens) == 0
	}
	return len(ids) == 1 && len(gens) == 1 && ids[0] == id.ClusterUUID && gens[0] == strconv.FormatUint(id.Generation, 10)
}

func (c *Client) discover(ctx context.Context) (ClusterIdentity, error) {
	var id ClusterIdentity
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/identity", nil)
	if err != nil {
		return id, err
	}
	res, err := c.httpClient.Do(req)
	if err != nil {
		return id, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		if res.StatusCode == 429 || (res.StatusCode >= 502 && res.StatusCode <= 504) {
			return id, fmt.Errorf("identity discovery unavailable (HTTP %d)", res.StatusCode)
		}
		return id, ErrGenerationMismatch
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, 4097))
	if err != nil {
		return id, err
	}
	if len(raw) > 4096 || json.Unmarshal(raw, &id) != nil || !idPattern.MatchString(id.ClusterUUID) || id.ClusterUUID == "00000000-0000-0000-0000-000000000000" || id.Generation == 0 || !id.matches(res.Header) {
		return id, ErrGenerationMismatch
	}
	return id, nil
}

func (c *Client) verifyRetry(ctx context.Context, key string) error {
	if err := c.ensureCurrent(key); err != nil {
		return err
	}
	bound, native := c.ClusterIdentity()
	if !native {
		return nil
	}
	remote, err := c.discover(ctx)
	if err != nil && !errors.Is(err, ErrGenerationMismatch) {
		return err
	}
	if err != nil || remote != bound {
		c.Retire()
	}
	return c.ensureCurrent(key)
}

func (c *Client) sessionContext(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.binding.lifetime, cancel)
	return ctx, func() { stop(); cancel() }
}

func (c *Client) send(client *http.Client, req *http.Request, key string) (*http.Response, error) {
	if err := c.ensureCurrent(key); err != nil {
		return nil, err
	}
	if id, native := c.ClusterIdentity(); native {
		req.Header.Set(clusterHeader, id.ClusterUUID)
		req.Header.Set(generationHeader, strconv.FormatUint(id.Generation, 10))
	}
	r, err := client.Do(req)
	if err == nil && !c.binding.id.matches(r.Header) {
		c.Retire()
	}
	if stale := c.ensureCurrent(key); stale != nil {
		if r != nil {
			r.Body.Close()
		}
		return nil, stale
	}
	return r, err
}

func (c *Client) checkResponse(status int, raw []byte, key string) error {
	if status == 409 {
		var msg struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &msg) == nil && msg.Error.Code == "GENERATION_MISMATCH" {
			c.Retire()
		}
	}
	return c.ensureCurrent(key)
}

func (c *Client) observeHeaders(h http.Header, key string) error {
	c.binding.mu.Lock()
	defer c.binding.mu.Unlock()
	if err := c.ensureCurrent(key); err != nil {
		return err
	}
	if global := h.Get("X-DB-Global-Ts"); global != "" {
		if ts, err := strconv.ParseUint(global, 10, 64); err == nil {
			observeMax(&c.lastGlobalTS, ts)
		}
	} else if h.Get("X-DB-Catalog-Version") == "" {
		if n, err := strconv.ParseUint(h.Get("X-DB-LSN"), 10, 64); err == nil {
			c.observeLSN(n)
		}
	}
	return nil
}

type Receipt struct {
	Source    ClusterIdentity `json:"source"`
	State     string          `json:"state"`
	SourceLSN uint64          `json:"source_lsn"`
	Result    json.RawMessage `json:"result"`
}

func (c *Client) LookupReceipt(ctx context.Context, source ClusterIdentity, scope, key, digest string) (*Receipt, error) {
	body := map[string]any{"source": source, "scope": scope, "key": key, "digest": digest}
	raw, _, err := c.doJSON(ctx, "POST", receiptPath, body, nil, "", false)
	if err != nil {
		return nil, err
	}
	var result Receipt
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, err
	}
	if result.Source != source {
		return nil, errors.New("incorrect receipt source")
	}
	return &result, nil
}
