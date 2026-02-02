package okhttp

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Cache interface {
	Get(key string) (*CacheEntry, io.ReadCloser, bool)
	Put(key string, entry *CacheEntry, body io.Reader) error
	Update(key string, entry *CacheEntry) error
	Delete(key string)
}

type CacheEntry struct {
	StatusCode   int
	Status       string
	Proto        string
	Header       Header
	Expiry       time.Time
	ETag         string
	LastModified string
	Vary         []string
	VaryValues   map[string]string
	SentAt       time.Time
	ReceivedAt   time.Time
}

func (e *CacheEntry) IsFresh() bool {
	if e == nil {
		return false
	}
	if e.Expiry.IsZero() {
		return false
	}
	return time.Now().Before(e.Expiry)
}

func (e *CacheEntry) toResponse(req *Request, body io.ReadCloser) *Response {
	if body == nil {
		body = io.NopCloser(bytes.NewReader(nil))
	}
	return &Response{
		StatusCode: e.StatusCode,
		Status:     e.Status,
		Proto:      e.Proto,
		Header:     cloneHeader(e.Header),
		Body:       body,
		Request:    req,
		SentAt:     e.SentAt,
		ReceivedAt: e.ReceivedAt,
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
	body  []byte
}

func NewMemoryCache(maxEntries int) *MemoryCache {
	return &MemoryCache{
		maxEntries: maxEntries,
		ll:         list.New(),
		cache:      make(map[string]*list.Element),
	}
}

func (c *MemoryCache) Get(key string) (*CacheEntry, io.ReadCloser, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ele, ok := c.cache[key]
	if !ok {
		return nil, nil, false
	}
	c.ll.MoveToFront(ele)
	item := ele.Value.(*cacheItem)
	body := io.NopCloser(bytes.NewReader(append([]byte(nil), item.body...)))
	return item.entry, body, true
}

func (c *MemoryCache) Put(key string, entry *CacheEntry, body io.Reader) error {
	if entry == nil {
		return errors.New("nil entry")
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele, ok := c.cache[key]; ok {
		c.ll.MoveToFront(ele)
		item := ele.Value.(*cacheItem)
		item.entry = entry
		item.body = data
		return nil
	}
	ele := c.ll.PushFront(&cacheItem{key: key, entry: entry, body: data})
	c.cache[key] = ele
	if c.maxEntries > 0 && c.ll.Len() > c.maxEntries {
		c.removeOldest()
	}
	return nil
}

func (c *MemoryCache) Update(key string, entry *CacheEntry) error {
	if entry == nil {
		return errors.New("nil entry")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ele, ok := c.cache[key]; ok {
		item := ele.Value.(*cacheItem)
		item.entry = entry
	}
	return nil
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

// DiskCache stores cache entries on disk.
type DiskCache struct {
	dir string
	mu  sync.Mutex
}

type diskMeta struct {
	StatusCode   int
	Status       string
	Proto        string
	Header       Header
	Expiry       int64
	ETag         string
	LastModified string
	Vary         []string
	VaryValues   map[string]string
	SentAt       int64
	ReceivedAt   int64
}

func NewDiskCache(dir string) (*DiskCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &DiskCache{dir: dir}, nil
}

func (d *DiskCache) Get(key string) (*CacheEntry, io.ReadCloser, bool) {
	metaPath := d.metaPath(key)
	bodyPath := d.bodyPath(key)
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		return nil, nil, false
	}
	var meta diskMeta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, nil, false
	}
	file, err := os.Open(bodyPath)
	if err != nil {
		return nil, nil, false
	}
	entry := &CacheEntry{
		StatusCode:   meta.StatusCode,
		Status:       meta.Status,
		Proto:        meta.Proto,
		Header:       meta.Header,
		Expiry:       time.Unix(0, meta.Expiry),
		ETag:         meta.ETag,
		LastModified: meta.LastModified,
		Vary:         meta.Vary,
		VaryValues:   meta.VaryValues,
		SentAt:       time.Unix(0, meta.SentAt),
		ReceivedAt:   time.Unix(0, meta.ReceivedAt),
	}
	return entry, file, true
}

func (d *DiskCache) Put(key string, entry *CacheEntry, body io.Reader) error {
	if entry == nil {
		return errors.New("nil entry")
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	metaPath := d.metaPath(key)
	bodyPath := d.bodyPath(key)
	tmpBody := bodyPath + ".tmp"
	tmpMeta := metaPath + ".tmp"

	bf, err := os.Create(tmpBody)
	if err != nil {
		return err
	}
	_, err = io.Copy(bf, body)
	if cerr := bf.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmpBody)
		return err
	}

	meta := diskMeta{
		StatusCode:   entry.StatusCode,
		Status:       entry.Status,
		Proto:        entry.Proto,
		Header:       entry.Header,
		Expiry:       entry.Expiry.UnixNano(),
		ETag:         entry.ETag,
		LastModified: entry.LastModified,
		Vary:         entry.Vary,
		VaryValues:   entry.VaryValues,
		SentAt:       entry.SentAt.UnixNano(),
		ReceivedAt:   entry.ReceivedAt.UnixNano(),
	}
	mb, err := json.Marshal(&meta)
	if err != nil {
		_ = os.Remove(tmpBody)
		return err
	}
	if err := os.WriteFile(tmpMeta, mb, 0o644); err != nil {
		_ = os.Remove(tmpBody)
		return err
	}
	if err := os.Rename(tmpBody, bodyPath); err != nil {
		return err
	}
	if err := os.Rename(tmpMeta, metaPath); err != nil {
		return err
	}
	return nil
}

func (d *DiskCache) Update(key string, entry *CacheEntry) error {
	if entry == nil {
		return errors.New("nil entry")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	metaPath := d.metaPath(key)
	meta := diskMeta{
		StatusCode:   entry.StatusCode,
		Status:       entry.Status,
		Proto:        entry.Proto,
		Header:       entry.Header,
		Expiry:       entry.Expiry.UnixNano(),
		ETag:         entry.ETag,
		LastModified: entry.LastModified,
		Vary:         entry.Vary,
		VaryValues:   entry.VaryValues,
		SentAt:       entry.SentAt.UnixNano(),
		ReceivedAt:   entry.ReceivedAt.UnixNano(),
	}
	mb, err := json.Marshal(&meta)
	if err != nil {
		return err
	}
	return os.WriteFile(metaPath, mb, 0o644)
}

func (d *DiskCache) Delete(key string) {
	_ = os.Remove(d.bodyPath(key))
	_ = os.Remove(d.metaPath(key))
}

func (d *DiskCache) metaPath(key string) string {
	return filepath.Join(d.dir, hashKey(key)+".meta")
}

func (d *DiskCache) bodyPath(key string) string {
	return filepath.Join(d.dir, hashKey(key)+".body")
}

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func cacheInterceptor(cache Cache) Interceptor {
	return func(ctx context.Context, req *Request, next Next) (*Response, error) {
		if cache == nil || req == nil {
			return next(ctx, req)
		}
		if !strings.EqualFold(req.Method, "GET") {
			return next(ctx, req)
		}
		if req.Header == nil {
			req.Header = NewHeader()
		}
		reqCC := parseCacheControl(req.Header.Get("Cache-Control"))
		if strings.Contains(strings.ToLower(req.Header.Get("Pragma")), "no-cache") {
			reqCC.noCache = true
		}
		if reqCC.noStore {
			return next(ctx, req)
		}

		key := cacheKey(req)
		entry, cachedBody, ok := cache.Get(key)
		if ok && entry != nil {
			if !entry.matchVary(req) {
				if cachedBody != nil {
					_ = cachedBody.Close()
				}
				entry = nil
				ok = false
			}
		}
		if ok && entry != nil && !entry.allowsRequest(req) {
			if cachedBody != nil {
				_ = cachedBody.Close()
			}
			entry = nil
			ok = false
		}
		if entry == nil {
			if reqCC.onlyIfCached {
				return onlyIfCachedResponse(req), nil
			}
			resp, err := next(ctx, req)
			if err != nil || resp == nil {
				return resp, err
			}
			if reqCC.noStore {
				return resp, nil
			}
			entry, ok = buildCacheEntry(resp)
			if !ok {
				return resp, nil
			}
			resp.Body = newCachingBody(resp.Body, func(body []byte) {
				_ = cache.Put(key, entry, bytes.NewReader(body))
			})
			return resp, nil
		}

		respCC := parseCacheControl(entry.Header.Get("Cache-Control"))
		now := time.Now()
		age := cacheResponseAge(entry, now)
		freshness := computeFreshnessLifetime(entry, respCC)
		if freshness == 0 && !entry.Expiry.IsZero() && !entry.ReceivedAt.IsZero() {
			if exp := entry.Expiry.Sub(entry.ReceivedAt); exp > 0 {
				freshness = exp
			}
		}
		if reqCC.maxAgeSet && freshness > 0 && reqCC.maxAge < freshness {
			freshness = reqCC.maxAge
		}
		minFresh := time.Duration(0)
		if reqCC.minFreshSet {
			minFresh = reqCC.minFresh
		}
		freshEnough := age+minFresh <= freshness
		if freshEnough && !reqCC.noCache && !hasConditions(req) {
			resp := entry.toResponse(req, cachedBody)
			req.setFinalProto(resp.Proto)
			return resp, nil
		}

		staleness := age - freshness
		if staleness < 0 {
			staleness = 0
		}
		if !reqCC.noCache && !respCC.mustRevalidate && !respCC.proxyRevalidate && !hasConditions(req) {
			allowed, ok := allowedStale(reqCC, respCC)
			if ok && staleness <= allowed {
				resp := entry.toResponse(req, cachedBody)
				req.setFinalProto(resp.Proto)
				return resp, nil
			}
		}

		if reqCC.onlyIfCached {
			if cachedBody != nil {
				_ = cachedBody.Close()
			}
			return onlyIfCachedResponse(req), nil
		}

		addConditionalHeaders(req, entry)
		resp, err := next(ctx, req)
		if err != nil || resp == nil {
			if entry != nil && cachedBody != nil && staleIfErrorAllowed(reqCC, respCC, staleness) {
				resp := entry.toResponse(req, cachedBody)
				req.setFinalProto(resp.Proto)
				return resp, nil
			}
			if cachedBody != nil {
				_ = cachedBody.Close()
			}
			return resp, err
		}

		if resp.StatusCode == 304 && entry != nil {
			updated := mergeCacheEntry(entry, resp)
			_ = cache.Update(key, updated)
			updatedResp := updated.toResponse(req, cachedBody)
			req.setFinalProto(updatedResp.Proto)
			return updatedResp, nil
		}

		if cachedBody != nil {
			_ = cachedBody.Close()
		}

		if reqCC.noStore {
			return resp, nil
		}
		entry, ok = buildCacheEntry(resp)
		if !ok {
			return resp, nil
		}
		resp.Body = newCachingBody(resp.Body, func(body []byte) {
			_ = cache.Put(key, entry, bytes.NewReader(body))
		})
		return resp, nil
	}
}

func cacheKey(req *Request) string {
	return strings.ToUpper(req.Method) + " " + req.URL.String()
}

type cacheControl struct {
	noStore                 bool
	noCache                 bool
	public                  bool
	maxAge                  time.Duration
	maxAgeSet               bool
	sMaxAge                 time.Duration
	sMaxAgeSet              bool
	maxStale                time.Duration
	maxStaleSet             bool
	maxStaleUnlimited       bool
	minFresh                time.Duration
	minFreshSet             bool
	onlyIfCached            bool
	mustRevalidate          bool
	proxyRevalidate         bool
	staleWhileRevalidate    time.Duration
	staleWhileRevalidateSet bool
	staleIfError            time.Duration
	staleIfErrorSet         bool
}

func parseCacheControl(value string) cacheControl {
	cc := cacheControl{}
	if value == "" {
		return cc
	}
	parts := strings.Split(value, ",")
	for _, part := range parts {
		directive := strings.TrimSpace(strings.ToLower(part))
		if directive == "" {
			continue
		}
		switch {
		case directive == "no-store":
			cc.noStore = true
		case directive == "no-cache" || strings.HasPrefix(directive, "no-cache="):
			cc.noCache = true
		case directive == "public":
			cc.public = true
		case directive == "only-if-cached":
			cc.onlyIfCached = true
		case directive == "must-revalidate":
			cc.mustRevalidate = true
		case directive == "proxy-revalidate":
			cc.proxyRevalidate = true
		case directive == "max-stale":
			cc.maxStaleSet = true
			cc.maxStaleUnlimited = true
		case strings.HasPrefix(directive, "max-age="):
			secs := strings.TrimPrefix(directive, "max-age=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.maxAge = time.Duration(n) * time.Second
				cc.maxAgeSet = true
			}
		case strings.HasPrefix(directive, "s-maxage="):
			secs := strings.TrimPrefix(directive, "s-maxage=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.sMaxAge = time.Duration(n) * time.Second
				cc.sMaxAgeSet = true
			}
		case strings.HasPrefix(directive, "max-stale="):
			secs := strings.TrimPrefix(directive, "max-stale=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.maxStale = time.Duration(n) * time.Second
				cc.maxStaleSet = true
			}
		case strings.HasPrefix(directive, "min-fresh="):
			secs := strings.TrimPrefix(directive, "min-fresh=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.minFresh = time.Duration(n) * time.Second
				cc.minFreshSet = true
			}
		case strings.HasPrefix(directive, "stale-while-revalidate="):
			secs := strings.TrimPrefix(directive, "stale-while-revalidate=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.staleWhileRevalidate = time.Duration(n) * time.Second
				cc.staleWhileRevalidateSet = true
			}
		case strings.HasPrefix(directive, "stale-if-error="):
			secs := strings.TrimPrefix(directive, "stale-if-error=")
			if n, err := strconv.Atoi(secs); err == nil {
				cc.staleIfError = time.Duration(n) * time.Second
				cc.staleIfErrorSet = true
			}
		}
	}
	return cc
}

func hasConditions(req *Request) bool {
	if req == nil || req.Header == nil {
		return false
	}
	if req.Header.Get("If-None-Match") != "" {
		return true
	}
	if req.Header.Get("If-Modified-Since") != "" {
		return true
	}
	return false
}

func addConditionalHeaders(req *Request, entry *CacheEntry) bool {
	if req == nil || entry == nil {
		return false
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	added := false
	if entry.ETag != "" && req.Header.Get("If-None-Match") == "" {
		req.Header.Set("If-None-Match", entry.ETag)
		added = true
	}
	if entry.LastModified != "" && req.Header.Get("If-Modified-Since") == "" {
		req.Header.Set("If-Modified-Since", entry.LastModified)
		added = true
	}
	if !added {
		if date := entry.Header.Get("Date"); date != "" && req.Header.Get("If-Modified-Since") == "" && req.Header.Get("If-None-Match") == "" {
			req.Header.Set("If-Modified-Since", date)
			added = true
		}
	}
	return added
}

func allowedStale(reqCC, respCC cacheControl) (time.Duration, bool) {
	var allowed time.Duration
	ok := false
	if reqCC.maxStaleSet {
		ok = true
		if reqCC.maxStaleUnlimited {
			allowed = time.Duration(1<<63 - 1)
		} else {
			allowed = reqCC.maxStale
		}
	}
	if respCC.staleWhileRevalidateSet {
		if !ok || respCC.staleWhileRevalidate > allowed {
			allowed = respCC.staleWhileRevalidate
			ok = true
		}
	}
	return allowed, ok
}

func staleIfErrorAllowed(reqCC, respCC cacheControl, staleness time.Duration) bool {
	var allowed time.Duration
	ok := false
	if respCC.staleIfErrorSet {
		allowed = respCC.staleIfError
		ok = true
	}
	if reqCC.staleIfErrorSet && reqCC.staleIfError > allowed {
		allowed = reqCC.staleIfError
		ok = true
	}
	if !ok {
		return false
	}
	return staleness <= allowed
}

func cacheResponseAge(entry *CacheEntry, now time.Time) time.Duration {
	if entry == nil {
		return 0
	}
	receivedAt := entry.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = now
	}
	sentAt := entry.SentAt
	if sentAt.IsZero() {
		sentAt = receivedAt
	}
	dateValue := time.Time{}
	if date := entry.Header.Get("Date"); date != "" {
		if t, err := parseHTTPTime(date); err == nil {
			dateValue = t
		}
	}
	apparentAge := time.Duration(0)
	if !dateValue.IsZero() {
		if diff := receivedAt.Sub(dateValue); diff > 0 {
			apparentAge = diff
		}
	}
	ageValue := parseAgeValue(entry.Header.Get("Age"))
	if ageValue > apparentAge {
		apparentAge = ageValue
	}
	responseDelay := receivedAt.Sub(sentAt)
	if responseDelay < 0 {
		responseDelay = 0
	}
	correctedInitialAge := apparentAge + responseDelay
	residentTime := now.Sub(receivedAt)
	if residentTime < 0 {
		residentTime = 0
	}
	return correctedInitialAge + residentTime
}

func computeFreshnessLifetime(entry *CacheEntry, respCC cacheControl) time.Duration {
	if entry == nil {
		return 0
	}
	if respCC.noCache {
		return 0
	}
	if respCC.sMaxAgeSet {
		return respCC.sMaxAge
	}
	if respCC.maxAgeSet {
		return respCC.maxAge
	}
	date := time.Time{}
	if v := entry.Header.Get("Date"); v != "" {
		if t, err := parseHTTPTime(v); err == nil {
			date = t
		}
	}
	if date.IsZero() {
		date = entry.ReceivedAt
	}
	if exp := entry.Header.Get("Expires"); exp != "" {
		if t, err := parseHTTPTime(exp); err == nil {
			lifetime := t.Sub(date)
			if lifetime < 0 {
				return 0
			}
			return lifetime
		}
	}
	if lm := entry.Header.Get("Last-Modified"); lm != "" && !date.IsZero() {
		if t, err := parseHTTPTime(lm); err == nil {
			if diff := date.Sub(t); diff > 0 {
				return diff / 10
			}
		}
	}
	return 0
}

func parseAgeValue(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

func onlyIfCachedResponse(req *Request) *Response {
	resp := &Response{
		StatusCode: 504,
		Status:     "504 Gateway Timeout",
		Proto:      "HTTP/1.1",
		Header:     NewHeader(),
		Body:       io.NopCloser(bytes.NewReader(nil)),
		Request:    req,
	}
	if req != nil {
		req.setFinalProto(resp.Proto)
	}
	return resp
}

func (e *CacheEntry) allowsRequest(req *Request) bool {
	if e == nil || req == nil || req.Header == nil {
		return true
	}
	if req.Header.Get("Authorization") == "" {
		return true
	}
	respCC := parseCacheControl(e.Header.Get("Cache-Control"))
	if respCC.public || respCC.mustRevalidate || respCC.proxyRevalidate || respCC.sMaxAgeSet || respCC.maxAgeSet {
		return true
	}
	return false
}

func buildCacheEntry(resp *Response) (*CacheEntry, bool) {
	if resp == nil || resp.Request == nil || !strings.EqualFold(resp.Request.Method, "GET") {
		return nil, false
	}
	cc := parseCacheControl(resp.HeaderGet("Cache-Control"))
	if cc.noStore {
		return nil, false
	}
	vary, ok := parseVary(resp.HeaderGet("Vary"))
	if !ok {
		return nil, false
	}
	if !isCacheableStatus(resp.StatusCode, cc, resp.HeaderGet("Expires") != "") {
		return nil, false
	}
	if resp.Request.Header != nil && resp.Request.Header.Get("Authorization") != "" {
		if !cc.public && !cc.mustRevalidate && !cc.proxyRevalidate && !cc.sMaxAgeSet && !cc.maxAgeSet {
			return nil, false
		}
	}
	entry := &CacheEntry{
		StatusCode:   resp.StatusCode,
		Status:       resp.Status,
		Proto:        resp.Proto,
		Header:       cloneHeader(resp.Header),
		ETag:         resp.HeaderGet("ETag"),
		LastModified: resp.HeaderGet("Last-Modified"),
		Vary:         vary,
		VaryValues:   buildVaryValues(resp.Request, vary),
		SentAt:       resp.SentAt,
		ReceivedAt:   resp.ReceivedAt,
	}
	if entry.ReceivedAt.IsZero() {
		entry.ReceivedAt = time.Now()
	}
	if entry.SentAt.IsZero() {
		entry.SentAt = entry.ReceivedAt
	}
	freshness := computeFreshnessLifetime(entry, cc)
	if freshness > 0 {
		entry.Expiry = entry.ReceivedAt.Add(freshness)
	}
	return entry, true
}

func isCacheableStatus(code int, cc cacheControl, hasExpires bool) bool {
	switch code {
	case 200, 203, 204, 300, 301, 404, 405, 410, 414, 501:
		return true
	case 302, 307, 308:
		return cc.maxAgeSet || cc.sMaxAgeSet || hasExpires
	default:
		return false
	}
}

func mergeCacheEntry(entry *CacheEntry, resp *Response) *CacheEntry {
	updated := *entry
	if resp == nil {
		return &updated
	}
	for _, key := range []string{"Cache-Control", "Expires", "ETag", "Last-Modified", "Date"} {
		if v := resp.HeaderGet(key); v != "" {
			updated.Header.Set(key, v)
		}
	}
	if v := resp.HeaderGet("ETag"); v != "" {
		updated.ETag = v
	}
	if v := resp.HeaderGet("Last-Modified"); v != "" {
		updated.LastModified = v
	}
	updated.SentAt = resp.SentAt
	updated.ReceivedAt = resp.ReceivedAt
	if updated.ReceivedAt.IsZero() {
		updated.ReceivedAt = time.Now()
	}
	if updated.SentAt.IsZero() {
		updated.SentAt = updated.ReceivedAt
	}
	cc := parseCacheControl(updated.Header.Get("Cache-Control"))
	freshness := computeFreshnessLifetime(&updated, cc)
	if freshness > 0 {
		updated.Expiry = updated.ReceivedAt.Add(freshness)
	} else {
		updated.Expiry = time.Time{}
	}
	return &updated
}

func parseVary(value string) ([]string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, true
	}
	parts := strings.Split(value, ",")
	var out []string
	for _, part := range parts {
		k := strings.TrimSpace(part)
		if k == "" {
			continue
		}
		if k == "*" {
			return nil, false
		}
		out = append(out, canonicalHeaderKey(k))
	}
	if len(out) == 0 {
		return nil, true
	}
	return out, true
}

func buildVaryValues(req *Request, vary []string) map[string]string {
	if req == nil || len(vary) == 0 {
		return nil
	}
	if req.Header == nil {
		return nil
	}
	out := make(map[string]string, len(vary))
	for _, k := range vary {
		out[k] = strings.Join(req.Header.Values(k), ",")
	}
	return out
}

func (e *CacheEntry) matchVary(req *Request) bool {
	if e == nil || len(e.Vary) == 0 {
		return true
	}
	if req == nil || req.Header == nil {
		return false
	}
	for _, k := range e.Vary {
		want := ""
		if e.VaryValues != nil {
			want = e.VaryValues[k]
		}
		got := strings.Join(req.Header.Values(k), ",")
		if got != want {
			return false
		}
	}
	return true
}

type cachingBody struct {
	rc       io.ReadCloser
	buf      bytes.Buffer
	complete func([]byte)
	once     sync.Once
	done     bool
}

func newCachingBody(rc io.ReadCloser, complete func([]byte)) *cachingBody {
	return &cachingBody{rc: rc, complete: complete}
}

func (c *cachingBody) Read(p []byte) (int, error) {
	if c.rc == nil {
		return 0, io.EOF
	}
	n, err := c.rc.Read(p)
	if n > 0 {
		_, _ = c.buf.Write(p[:n])
	}
	if err == io.EOF {
		c.done = true
		c.finish()
	}
	return n, err
}

func (c *cachingBody) Close() error {
	if c.rc != nil {
		_ = c.rc.Close()
	}
	if c.done {
		c.finish()
	}
	return nil
}

func (c *cachingBody) finish() {
	c.once.Do(func() {
		if c.complete != nil {
			c.complete(c.buf.Bytes())
		}
	})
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
