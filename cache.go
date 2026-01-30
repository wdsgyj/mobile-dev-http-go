package okhttp

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Cache interface {
	Get(key string) (*CacheEntry, bool)
	Put(key string, entry *CacheEntry)
	Delete(key string)
}

type CacheEntry struct {
	StatusCode int
	Status     string
	Header     Header
	Body       []byte
	Expiry     time.Time
}

func (e *CacheEntry) toResponse(req *Request) *Response {
	return &Response{
		StatusCode: e.StatusCode,
		Status:     e.Status,
		Proto:      "HTTP/1.1",
		Header:     cloneHeader(e.Header),
		Body:       append([]byte(nil), e.Body...),
		Request:    req,
	}
}

type MemoryCache struct {
	mu         sync.Mutex
	maxEntries int
	ll         *list.List
	cache      map[string]*list.Element
}

type cacheItem struct {
	key   string
	entry *CacheEntry
}

func NewMemoryCache(maxEntries int) *MemoryCache {
	return &MemoryCache{
		maxEntries: maxEntries,
		ll:         list.New(),
		cache:      make(map[string]*list.Element),
	}
}

func (c *MemoryCache) Get(key string) (*CacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ele, ok := c.cache[key]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(ele)
	item := ele.Value.(*cacheItem)
	return item.entry, true
}

func (c *MemoryCache) Put(key string, entry *CacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele, ok := c.cache[key]; ok {
		c.ll.MoveToFront(ele)
		ele.Value.(*cacheItem).entry = entry
		return
	}
	ele := c.ll.PushFront(&cacheItem{key: key, entry: entry})
	c.cache[key] = ele
	if c.maxEntries > 0 && c.ll.Len() > c.maxEntries {
		c.removeOldest()
	}
}

func (c *MemoryCache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele, ok := c.cache[key]; ok {
		c.removeElement(ele)
	}
}

func (c *MemoryCache) removeOldest() {
	ele := c.ll.Back()
	if ele != nil {
		c.removeElement(ele)
	}
}

func (c *MemoryCache) removeElement(ele *list.Element) {
	c.ll.Remove(ele)
	item := ele.Value.(*cacheItem)
	delete(c.cache, item.key)
}

func cacheInterceptor(cache Cache) Interceptor {
	return func(ctx context.Context, req *Request, next Next) (*Response, error) {
		if cache == nil || req == nil {
			return next(ctx, req)
		}
		if !strings.EqualFold(req.Method, "GET") {
			return next(ctx, req)
		}
		if cc := parseCacheControl(req.Header.Get("Cache-Control")); cc.noStore || cc.noCache {
			return next(ctx, req)
		}

		key := cacheKey(req)
		if entry, ok := cache.Get(key); ok {
			if !entry.Expiry.IsZero() && time.Now().Before(entry.Expiry) {
				return entry.toResponse(req), nil
			}
			cache.Delete(key)
		}

		resp, err := next(ctx, req)
		if err != nil || resp == nil {
			return resp, err
		}
		entry, ok := buildCacheEntry(resp)
		if ok {
			cache.Put(key, entry)
		}
		return resp, err
	}
}

func cacheKey(req *Request) string {
	return strings.ToUpper(req.Method) + " " + req.URL.String()
}

type cacheControl struct {
	noStore bool
	noCache bool
	maxAge  time.Duration
	set     bool
}

func parseCacheControl(value string) cacheControl {
	cc := cacheControl{}
	if value == "" {
		return cc
	}
	parts := strings.Split(value, ",")
	for _, part := range parts {
		directive := strings.TrimSpace(strings.ToLower(part))
		switch {
		case directive == "no-store":
			cc.noStore = true
		case directive == "no-cache":
			cc.noCache = true
		case strings.HasPrefix(directive, "max-age="):
			secs := strings.TrimPrefix(directive, "max-age=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.maxAge = time.Duration(n) * time.Second
				cc.set = true
			}
		}
	}
	return cc
}

func buildCacheEntry(resp *Response) (*CacheEntry, bool) {
	if resp.Request == nil || !strings.EqualFold(resp.Request.Method, "GET") {
		return nil, false
	}
	if resp.StatusCode != 200 {
		return nil, false
	}
	cc := parseCacheControl(resp.HeaderGet("Cache-Control"))
	if cc.noStore {
		return nil, false
	}
	var expiry time.Time
	if cc.set {
		expiry = time.Now().Add(cc.maxAge)
	} else if exp := resp.HeaderGet("Expires"); exp != "" {
		if t, err := parseHTTPTime(exp); err == nil {
			expiry = t
		}
	}
	if expiry.IsZero() {
		return nil, false
	}
	return &CacheEntry{
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Header:     cloneHeader(resp.Header),
		Body:       bytes.Clone(resp.Body),
		Expiry:     expiry,
	}, true
}

func parseHTTPTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, errors.New("empty time")
	}
	formats := []string{
		"Mon, 02 Jan 2006 15:04:05 GMT",
		time.RFC1123,
		time.RFC1123Z,
		time.RFC850,
		time.ANSIC,
	}
	var lastErr error
	for _, f := range formats {
		if t, err := time.Parse(f, value); err == nil {
			return t, nil
		} else {
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("invalid time")
	}
	return time.Time{}, lastErr
}
