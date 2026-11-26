package kv

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned by Client.Get for missing keys.
var ErrNotFound = errors.New("kv: key not found")

// Client talks to a raftkv cluster. It discovers the leader by following
// redirects, fails over to other servers on errors, and retries writes with
// a stable (ClientID, Seq) pair so a retried write is applied at most once.
//
// A Client issues one request at a time; methods are safe for concurrent use
// but are serialized.
type Client struct {
	mu      sync.Mutex
	servers []string
	cur     int
	http    *http.Client
	id      uint64
	seq     uint64
	// Backoff is the pause between attempts. Default 100ms.
	Backoff time.Duration
}

// NewClient returns a client for the given server addresses (host:port).
func NewClient(servers []string) *Client {
	var b [8]byte
	_, _ = rand.Read(b[:])
	id := binary.LittleEndian.Uint64(b[:]) | 1 // never zero
	norm := make([]string, len(servers))
	for i, s := range servers {
		norm[i] = strings.TrimPrefix(strings.TrimSuffix(s, "/"), "http://")
	}
	return &Client{
		servers: norm,
		http:    &http.Client{Timeout: 10 * time.Second},
		id:      id,
		Backoff: 100 * time.Millisecond,
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	_, err := c.do(ctx, http.MethodPut, "/kv/"+url.PathEscape(key), value, true)
	return err
}

// Delete removes key.
func (c *Client) Delete(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	_, err := c.do(ctx, http.MethodDelete, "/kv/"+url.PathEscape(key), "", true)
	return err
}

// Get performs a linearizable read of key.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := c.do(ctx, http.MethodGet, "/kv/"+url.PathEscape(key), "", false)
	if err != nil {
		return "", err
	}
	var g getBody
	if err := json.Unmarshal(body, &g); err != nil {
		return "", fmt.Errorf("kv: decode response: %w", err)
	}
	return g.Value, nil
}

// AddMember asks the cluster to add a voting member.
func (c *Client) AddMember(ctx context.Context, id uint64, addr string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := json.Marshal(map[string]any{"id": id, "addr": addr})
	if err != nil {
		return fmt.Errorf("kv: encode member: %w", err)
	}
	_, err = c.do(ctx, http.MethodPost, "/cluster/members", string(body), false)
	return err
}

// RemoveMember asks the cluster to remove a voting member.
func (c *Client) RemoveMember(ctx context.Context, id uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.do(ctx, http.MethodDelete, "/cluster/members/"+strconv.FormatUint(id, 10), "", false)
	return err
}

// Status fetches /status from one specific server.
func (c *Client) Status(ctx context.Context, server string) (StatusBody, error) {
	var st StatusBody
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+strings.TrimPrefix(server, "http://")+"/status", nil)
	if err != nil {
		return st, fmt.Errorf("kv: status: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return st, fmt.Errorf("kv: status: %w", err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return st, fmt.Errorf("kv: status: decode: %w", err)
	}
	return st, nil
}

// do sends a request, retrying across servers until success, a definitive
// error, or ctx expiry.
func (c *Client) do(ctx context.Context, method, path, body string, dedup bool) ([]byte, error) {
	var lastErr error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("kv: %s %s: %w (last error: %v)", method, path, ctx.Err(), lastErr)
			case <-time.After(c.Backoff):
			}
		}
		server := c.servers[c.cur]
		req, err := http.NewRequestWithContext(ctx, method, "http://"+server+path, strings.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("kv: build request: %w", err)
		}
		if dedup {
			req.Header.Set(HeaderClientID, strconv.FormatUint(c.id, 10))
			req.Header.Set(HeaderSeq, strconv.FormatUint(c.seq, 10))
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("kv: %s %s: %w", method, path, ctx.Err())
			}
			lastErr = err
			c.next()
			continue
		}
		data, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		// Remember where redirects led us: that is the leader.
		c.remember(resp.Request.URL.Host)
		switch {
		case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent:
			if rerr != nil {
				return nil, fmt.Errorf("kv: read response: %w", rerr)
			}
			return data, nil
		case resp.StatusCode == http.StatusNotFound:
			return nil, ErrNotFound
		case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusConflict:
			return nil, fmt.Errorf("kv: %s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(data)))
		default:
			lastErr = fmt.Errorf("%s from %s: %s", resp.Status, server, strings.TrimSpace(string(data)))
			c.next()
		}
	}
}

// Close releases idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

func (c *Client) next() { c.cur = (c.cur + 1) % len(c.servers) }

func (c *Client) remember(host string) {
	for i, s := range c.servers {
		if s == host {
			c.cur = i
			return
		}
	}
}
