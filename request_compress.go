package okhttp

import (
	"bytes"
	"errors"
	"io"
	"strings"

	"compress/gzip"
	"compress/zlib"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

// NewRequestCompressed creates a request with a compressed byte-slice body.
func NewRequestCompressed(method, rawurl, encoding string, body []byte) (*Request, error) {
	req, err := NewRequest(method, rawurl, nil)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return req, nil
	}
	compressed, err := compressBytes(encoding, body)
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(compressed))
	req.ContentLength = int64(len(compressed))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(compressed)), nil
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	req.Header.Set("Content-Encoding", encoding)
	return req, nil
}

// NewRequestReaderCompressed creates a request with a streaming compressed body.
func NewRequestReaderCompressed(method, rawurl, encoding string, body io.Reader) (*Request, error) {
	req, err := NewRequestReader(method, rawurl, nil)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return req, nil
	}
	pr, pw := io.Pipe()
	wc, err := newEncoder(pw, encoding)
	if err != nil {
		_ = pw.CloseWithError(err)
		return nil, err
	}
	go func() {
		_, copyErr := io.Copy(wc, body)
		closeErr := wc.Close()
		if copyErr != nil {
			_ = pw.CloseWithError(copyErr)
			return
		}
		_ = pw.CloseWithError(closeErr)
	}()
	if req.Header == nil {
		req.Header = NewHeader()
	}
	req.Header.Set("Content-Encoding", encoding)
	req.Body = pr
	req.ContentLength = -1
	req.GetBody = nil
	return req, nil
}

func NewRequestGzip(method, rawurl string, body []byte) (*Request, error) {
	return NewRequestCompressed(method, rawurl, "gzip", body)
}

func NewRequestDeflate(method, rawurl string, body []byte) (*Request, error) {
	return NewRequestCompressed(method, rawurl, "deflate", body)
}

func NewRequestBrotli(method, rawurl string, body []byte) (*Request, error) {
	return NewRequestCompressed(method, rawurl, "br", body)
}

func NewRequestZstd(method, rawurl string, body []byte) (*Request, error) {
	return NewRequestCompressed(method, rawurl, "zstd", body)
}

func NewRequestReaderGzip(method, rawurl string, body io.Reader) (*Request, error) {
	return NewRequestReaderCompressed(method, rawurl, "gzip", body)
}

func NewRequestReaderDeflate(method, rawurl string, body io.Reader) (*Request, error) {
	return NewRequestReaderCompressed(method, rawurl, "deflate", body)
}

func NewRequestReaderBrotli(method, rawurl string, body io.Reader) (*Request, error) {
	return NewRequestReaderCompressed(method, rawurl, "br", body)
}

func NewRequestReaderZstd(method, rawurl string, body io.Reader) (*Request, error) {
	return NewRequestReaderCompressed(method, rawurl, "zstd", body)
}

func compressBytes(encoding string, body []byte) ([]byte, error) {
	var buf bytes.Buffer
	wc, err := newEncoder(&buf, encoding)
	if err != nil {
		return nil, err
	}
	if _, err := wc.Write(body); err != nil {
		_ = wc.Close()
		return nil, err
	}
	if err := wc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func newEncoder(w io.Writer, encoding string) (io.WriteCloser, error) {
	switch strings.ToLower(encoding) {
	case "gzip":
		return gzip.NewWriter(w), nil
	case "deflate":
		return zlib.NewWriter(w), nil
	case "br":
		return brotli.NewWriter(w), nil
	case "zstd", "x-zstd":
		enc, err := zstd.NewWriter(w)
		if err != nil {
			return nil, err
		}
		return enc, nil
	default:
		return nil, errors.New("unsupported content-encoding")
	}
}
