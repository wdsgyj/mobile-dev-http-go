package okhttp

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestInterceptorOrder(t *testing.T) {
	var mu sync.Mutex
	order := []string{}
	mk := func(label string) Interceptor {
		return func(ctx context.Context, req *Request, next Next) (*Response, error) {
			mu.Lock()
			order = append(order, label+"-pre")
			mu.Unlock()
			resp, err := next(ctx, req)
			mu.Lock()
			order = append(order, label+"-post")
			mu.Unlock()
			return resp, err
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewClient(Options{Interceptors: []Interceptor{mk("a"), mk("b")}})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	want := []string{"a-pre", "b-pre", "b-post", "a-post"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order mismatch: got %v want %v", order, want)
	}
}

func TestRetryOnStatus(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status: got %d want %d", resp.StatusCode, http.StatusOK)
	}
	if string(resp.Body) != "ok" {
		t.Fatalf("body: %q", resp.Body)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("hits: got %d want 2", got)
	}
}

func TestRedirectPostToGet(t *testing.T) {
	var method string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/start":
			w.Header().Set("Location", "/next")
			w.WriteHeader(http.StatusFound)
		case "/next":
			method = r.Method
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Post(srv.URL+"/start", "text/plain", []byte("hi"))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if method != http.MethodGet {
		t.Fatalf("redirect method: got %s want %s", method, http.MethodGet)
	}
}

func TestCacheHit(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("cached"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	if string(resp1.Body) != "cached" {
		t.Fatalf("first body: %q", resp1.Body)
	}

	resp2, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	if string(resp2.Body) != "cached" {
		t.Fatalf("cache body: %q", resp2.Body)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secure"))
	}))
	defer srv.Close()

	client := NewClient(Options{
		TLSConfig: &tls.Config{InsecureSkipVerify: true},
	})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("tls get: %v", err)
	}
	if string(resp.Body) != "secure" {
		t.Fatalf("body: %q", resp.Body)
	}
}

func TestChunked(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Transfer-Encoding", "chunked")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("chunked-body"))
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(resp.Body) != "chunked-body" {
		t.Fatalf("body: %q", resp.Body)
	}
}

func TestHeaderCanonicalization(t *testing.T) {
	req, err := NewRequest("GET", "http://example.com", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("x-test", "a")
	if got := req.Header.Get("X-Test"); got != "a" {
		t.Fatalf("header get: %q", got)
	}
}

func TestRedirectDropsAuthOnCrossHost(t *testing.T) {
	var sawAuth string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	client := NewClient(Options{})
	req, err := NewRequest("GET", srv.URL, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer token")
	_, _ = client.Do(req)
	if strings.TrimSpace(sawAuth) != "" {
		t.Fatalf("auth header should be dropped")
	}
}
