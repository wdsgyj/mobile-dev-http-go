package okhttp

import (
	"net/textproto"
	"strings"
)

type Header map[string][]string

func NewHeader() Header {
	return make(Header)
}

func (h Header) Add(key, value string) {
	if h == nil {
		return
	}
	k := canonicalHeaderKey(key)
	h[k] = append(h[k], value)
}

func (h Header) Set(key, value string) {
	if h == nil {
		return
	}
	k := canonicalHeaderKey(key)
	h[k] = []string{value}
}

func (h Header) Get(key string) string {
	if h == nil {
		return ""
	}
	k := canonicalHeaderKey(key)
	v := h[k]
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func (h Header) Del(key string) {
	if h == nil {
		return
	}
	k := canonicalHeaderKey(key)
	delete(h, k)
}

func (h Header) Values(key string) []string {
	if h == nil {
		return nil
	}
	k := canonicalHeaderKey(key)
	v := h[k]
	if len(v) == 0 {
		return nil
	}
	out := make([]string, len(v))
	copy(out, v)
	return out
}

func cloneHeader(h Header) Header {
	if h == nil {
		return make(Header)
	}
	cpy := make(Header, len(h))
	for k, v := range h {
		vv := make([]string, len(v))
		copy(vv, v)
		cpy[k] = vv
	}
	return cpy
}

func canonicalHeaderKey(key string) string {
	if key == "" {
		return ""
	}
	return textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(key))
}
