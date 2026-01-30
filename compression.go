package okhttp

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

const defaultAcceptEncoding = "gzip, deflate, br, zstd"

func (c *Client) compressionInterceptor() Interceptor {
	return func(ctx context.Context, req *Request, next Next) (*Response, error) {
		if req == nil {
			return next(ctx, req)
		}
		if req.Header == nil {
			req.Header = NewHeader()
		}
		if !req.autoDecompress {
			if req.Header.Get("Accept-Encoding") == "" {
				req.Header.Set("Accept-Encoding", defaultAcceptEncoding)
				req.autoDecompress = true
			}
		}
		resp, err := next(ctx, req)
		if err != nil || resp == nil {
			return resp, err
		}
		if !req.autoDecompress {
			return resp, nil
		}
		decoded, derr := maybeDecodeResponse(resp, true)
		if derr != nil {
			_ = resp.Body.Close()
			return nil, derr
		}
		return decoded, nil
	}
}

func maybeDecodeResponse(resp *Response, auto bool) (*Response, error) {
	if resp == nil || !auto {
		return resp, nil
	}
	if resp.Body == nil {
		return resp, nil
	}
	encHeader := resp.HeaderGet("Content-Encoding")
	encs := parseEncodings(encHeader)
	if len(encs) == 0 {
		return resp, nil
	}
	decoded, err := decodeBody(resp.Body, encs)
	if err != nil {
		return nil, err
	}
	resp.Body = decoded
	resp.ContentLength = -1
	if resp.Header != nil {
		resp.Header.Del("Content-Encoding")
		resp.Header.Del("Content-Length")
		resp.Header.Del("Transfer-Encoding")
	}
	return resp, nil
}

func parseEncodings(value string) []string {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "identity") {
		return nil
	}
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		enc := strings.TrimSpace(strings.ToLower(p))
		if enc == "" || enc == "identity" {
			continue
		}
		out = append(out, enc)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

type readerCloser struct {
	reader  io.Reader
	closers []io.Closer
}

func (r *readerCloser) Read(p []byte) (int, error) {
	return r.reader.Read(p)
}

func (r *readerCloser) Close() error {
	var first error
	for _, c := range r.closers {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func decodeBody(body io.ReadCloser, encs []string) (io.ReadCloser, error) {
	if body == nil {
		return nil, errors.New("nil body")
	}
	reader := io.Reader(body)
	closers := []io.Closer{body}
	for i := len(encs) - 1; i >= 0; i-- {
		enc := encs[i]
		switch enc {
		case "gzip":
			gr, err := gzip.NewReader(reader)
			if err != nil {
				closeAll(closers)
				return nil, err
			}
			reader = gr
			closers = append(closers, gr)
		case "deflate":
			zr, err := zlib.NewReader(reader)
			if err != nil {
				closeAll(closers)
				return nil, err
			}
			reader = zr
			closers = append(closers, zr)
		case "br":
			reader = brotli.NewReader(reader)
		case "zstd", "x-zstd":
			zr, err := zstd.NewReader(reader)
			if err != nil {
				closeAll(closers)
				return nil, err
			}
			reader = zr
			closers = append(closers, zstdCloser{zr})
		case "identity":
			// no-op
		default:
			closeAll(closers)
			return nil, fmt.Errorf("unsupported content-encoding: %s", enc)
		}
	}
	return &readerCloser{reader: reader, closers: closers}, nil
}

func closeAll(closers []io.Closer) {
	for _, c := range closers {
		_ = c.Close()
	}
}

type zstdCloser struct {
	*zstd.Decoder
}

func (z zstdCloser) Close() error {
	z.Decoder.Close()
	return nil
}
