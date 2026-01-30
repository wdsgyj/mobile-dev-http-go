package okhttp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

func (c *Client) roundTripH2(ctx context.Context, conn net.Conn, req *Request) (*Response, error) {
	frRead := http2.NewFramer(conn, conn)
	frWrite := http2.NewFramer(conn, conn)

	deadline := deadlineFromContext(ctx, c.timeout)
	if !deadline.IsZero() {
		_ = conn.SetDeadline(deadline)
	}

	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		return nil, err
	}
	if err := frWrite.WriteSettings(
		http2.Setting{ID: http2.SettingEnablePush, Val: 0},
		http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1 << 20},
	); err != nil {
		return nil, err
	}
	_ = frWrite.WriteWindowUpdate(0, 1<<20)

	streamID := uint32(1)
	if err := writeH2Headers(frWrite, req, streamID, req.Body == nil); err != nil {
		return nil, err
	}
	if req.Body != nil {
		if err := writeH2Body(frWrite, req.Body, streamID); err != nil {
			return nil, err
		}
	}

	headers, status, err := readH2ResponseHeadersWithWriter(frRead, frWrite)
	if err != nil {
		return nil, err
	}

	pr, pw := io.Pipe()
	go func() {
		defer func() {
			_ = pw.Close()
			_ = conn.Close()
		}()
		for {
			f, err := frRead.ReadFrame()
			if err != nil {
				_ = pw.CloseWithError(err)
				return
			}
			switch f := f.(type) {
			case *http2.DataFrame:
				if f.StreamID != streamID {
					continue
				}
				data := f.Data()
				if len(data) > 0 {
					_, _ = pw.Write(data)
					_ = frWrite.WriteWindowUpdate(streamID, uint32(len(data)))
					_ = frWrite.WriteWindowUpdate(0, uint32(len(data)))
				}
				if f.StreamEnded() {
					return
				}
			case *http2.HeadersFrame:
				if f.StreamID != streamID {
					continue
				}
				if f.StreamEnded() {
					return
				}
			case *http2.SettingsFrame:
				if !f.IsAck() {
					_ = frWrite.WriteSettingsAck()
				}
			case *http2.GoAwayFrame:
				return
			case *http2.RSTStreamFrame:
				if f.StreamID == streamID {
					_ = pw.CloseWithError(errors.New("stream reset"))
					return
				}
			}
		}
	}()

	resp := &Response{
		StatusCode: status,
		Status:     httpStatusText(status),
		Proto:      "HTTP/2.0",
		Header:     headers,
		Body:       &h2Body{rc: pr, conn: conn},
		Request:    req,
	}
	_ = conn.SetDeadline(time.Time{})
	return resp, nil
}

type h2Body struct {
	rc   io.ReadCloser
	conn net.Conn
}

func (b *h2Body) Read(p []byte) (int, error) {
	return b.rc.Read(p)
}

func (b *h2Body) Close() error {
	_ = b.conn.Close()
	return b.rc.Close()
}

func writeH2Headers(fr *http2.Framer, req *Request, streamID uint32, endStream bool) error {
	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	scheme := "https"
	if req.URL != nil && req.URL.Scheme != "" {
		scheme = req.URL.Scheme
	}
	path := "/"
	if req.URL != nil {
		if p := req.URL.RequestURI(); p != "" {
			path = p
		}
	}
	authority := req.URL.Host
	if req.Host != "" {
		authority = req.Host
	}
	_ = enc.WriteField(hpack.HeaderField{Name: ":method", Value: req.Method})
	_ = enc.WriteField(hpack.HeaderField{Name: ":scheme", Value: scheme})
	_ = enc.WriteField(hpack.HeaderField{Name: ":path", Value: path})
	_ = enc.WriteField(hpack.HeaderField{Name: ":authority", Value: authority})
	for k, vv := range req.Header {
		name := strings.ToLower(k)
		if name == "host" {
			continue
		}
		for _, v := range vv {
			_ = enc.WriteField(hpack.HeaderField{Name: name, Value: v})
		}
	}
	return fr.WriteHeaders(http2.HeadersFrameParam{
		StreamID:      streamID,
		BlockFragment: buf.Bytes(),
		EndHeaders:    true,
		EndStream:     endStream,
	})
}

func writeH2Body(fr *http2.Framer, body io.ReadCloser, streamID uint32) error {
	defer func() {
		_ = body.Close()
	}()
	buf := make([]byte, 16*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if err := fr.WriteData(streamID, false, buf[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return fr.WriteData(streamID, true, nil)
		}
		if err != nil {
			return err
		}
	}
}

func readH2ResponseHeaders(fr *http2.Framer) (Header, int, error) {
	return readH2ResponseHeadersWithWriter(fr, nil)
}

func readH2ResponseHeadersWithWriter(fr *http2.Framer, fw *http2.Framer) (Header, int, error) {
	headers := NewHeader()
	status := 0
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			return nil, 0, err
		}
		switch f := f.(type) {
		case *http2.HeadersFrame:
			if f.StreamID != 1 {
				continue
			}
			block := append([]byte(nil), f.HeaderBlockFragment()...)
			for !f.HeadersEnded() {
				cf, err := fr.ReadFrame()
				if err != nil {
					return nil, 0, err
				}
				cont, ok := cf.(*http2.ContinuationFrame)
				if !ok || cont.StreamID != f.StreamID {
					return nil, 0, errors.New("unexpected frame")
				}
				block = append(block, cont.HeaderBlockFragment()...)
				if cont.HeadersEnded() {
					break
				}
			}
			dec := hpack.NewDecoder(4096, func(hf hpack.HeaderField) {
				if hf.Name == ":status" {
					if v, err := strconv.Atoi(hf.Value); err == nil {
						status = v
					}
					return
				}
				headers.Add(canonicalHeaderKey(hf.Name), hf.Value)
			})
			if _, err := dec.Write(block); err != nil {
				return nil, 0, err
			}
			if status == 0 {
				return nil, 0, errors.New("missing status")
			}
			return headers, status, nil
		case *http2.SettingsFrame:
			if !f.IsAck() && fw != nil {
				_ = fw.WriteSettingsAck()
			}
		case *http2.GoAwayFrame:
			return nil, 0, errors.New("server goaway")
		}
	}
}

func httpStatusText(code int) string {
	return strconv.Itoa(code) + " " + statusText(code)
}

func statusText(code int) string {
	switch code {
	case 200:
		return "OK"
	case 204:
		return "No Content"
	case 301:
		return "Moved Permanently"
	case 302:
		return "Found"
	case 303:
		return "See Other"
	case 304:
		return "Not Modified"
	case 400:
		return "Bad Request"
	case 401:
		return "Unauthorized"
	case 403:
		return "Forbidden"
	case 404:
		return "Not Found"
	case 500:
		return "Internal Server Error"
	case 502:
		return "Bad Gateway"
	case 503:
		return "Service Unavailable"
	case 504:
		return "Gateway Timeout"
	default:
		return ""
	}
}
