package okhttp

import "io"

// Response represents an HTTP response.
type Response struct {
	StatusCode    int
	Status        string
	Proto         string
	Header        Header
	Body          io.ReadCloser
	ContentLength int64
	Request       *Request
}

func (r *Response) HeaderValues(key string) []string {
	if r == nil {
		return nil
	}
	return r.Header.Values(key)
}

func (r *Response) HeaderGet(key string) string {
	if r == nil {
		return ""
	}
	return r.Header.Get(key)
}
