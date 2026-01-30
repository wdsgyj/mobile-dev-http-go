package okhttp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"strconv"
	"strings"
	"time"
)

func (c *Client) roundTrip(ctx context.Context, req *Request) (*Response, error) {
	if req == nil {
		return nil, ErrNilRequest
	}
	if req.URL == nil {
		return nil, errors.New("nil url")
	}

	addr, useTLS, hostHeader, err := requestAddress(req)
	if err != nil {
		return nil, err
	}

	key := poolKey(useTLS, addr)
	pc := c.pool.get(key)
	if pc == nil {
		pc, err = c.dial(ctx, addr, useTLS)
		if err != nil {
			return nil, err
		}
		pc.key = key
	}

	resp, keep, err := c.writeRead(ctx, pc, req, hostHeader)
	if err != nil {
		_ = pc.conn.Close()
		return nil, err
	}
	if keep {
		pc.br.Reset(pc.conn)
		pc.bw.Reset(pc.conn)
		c.pool.put(pc)
	} else {
		_ = pc.conn.Close()
	}
	return resp, nil
}

func (c *Client) dial(ctx context.Context, addr string, useTLS bool) (*pooledConn, error) {
	dialer := &net.Dialer{
		Timeout:   c.cfg.DialTimeout,
		KeepAlive: c.cfg.KeepAlive,
	}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if useTLS {
		tlsConn, err := c.wrapTLS(ctx, conn, addr)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tlsConn
	}
	return &pooledConn{
		conn: conn,
		br:   bufio.NewReader(conn),
		bw:   bufio.NewWriter(conn),
	}, nil
}

func (c *Client) wrapTLS(ctx context.Context, conn net.Conn, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	cfg := &tls.Config{}
	if c.tlsConfig != nil {
		cfg = c.tlsConfig.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	tlsConn := tls.Client(conn, cfg)
	deadline := deadlineFromContext(ctx, c.cfg.TLSHandshakeTimeout)
	if !deadline.IsZero() {
		_ = tlsConn.SetDeadline(deadline)
	}
	if err := tlsConn.Handshake(); err != nil {
		return nil, err
	}
	_ = tlsConn.SetDeadline(time.Time{})
	return tlsConn, nil
}

func (c *Client) writeRead(ctx context.Context, pc *pooledConn, req *Request, hostHeader string) (*Response, bool, error) {
	deadline := deadlineFromContext(ctx, c.timeout)
	if !deadline.IsZero() {
		_ = pc.conn.SetDeadline(deadline)
	}

	if err := writeRequest(pc.bw, req, hostHeader); err != nil {
		return nil, false, err
	}
	if err := pc.bw.Flush(); err != nil {
		return nil, false, err
	}

	resp, keep, err := readResponse(pc.br, req)
	if err != nil {
		return nil, false, err
	}
	_ = pc.conn.SetDeadline(time.Time{})
	return resp, keep, nil
}

func writeRequest(w *bufio.Writer, req *Request, hostHeader string) error {
	path := req.URL.RequestURI()
	if path == "" {
		path = "/"
	}
	if _, err := fmt.Fprintf(w, "%s %s HTTP/1.1\r\n", req.Method, path); err != nil {
		return err
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	if hostHeader != "" {
		if req.Host != "" {
			req.Header.Set("Host", req.Host)
		} else {
			req.Header.Set("Host", hostHeader)
		}
	}
	if len(req.Body) > 0 {
		if req.Header.Get("Content-Length") == "" {
			req.Header.Set("Content-Length", strconv.Itoa(len(req.Body)))
		}
	}
	if req.Header.Get("Connection") == "" {
		req.Header.Set("Connection", "keep-alive")
	}
	for k, vv := range req.Header {
		for _, v := range vv {
			if _, err := fmt.Fprintf(w, "%s: %s\r\n", k, v); err != nil {
				return err
			}
		}
	}
	if _, err := w.WriteString("\r\n"); err != nil {
		return err
	}
	if len(req.Body) > 0 {
		if _, err := w.Write(req.Body); err != nil {
			return err
		}
	}
	return nil
}

func readResponse(r *bufio.Reader, req *Request) (*Response, bool, error) {
	tp := textproto.NewReader(r)
	statusLine, err := tp.ReadLine()
	if err != nil {
		return nil, false, err
	}
	proto, code, statusText, err := parseStatusLine(statusLine)
	if err != nil {
		return nil, false, err
	}
	mh, err := tp.ReadMIMEHeader()
	if err != nil {
		return nil, false, err
	}
	headers := make(Header, len(mh))
	for k, v := range mh {
		vv := make([]string, len(v))
		copy(vv, v)
		headers[canonicalHeaderKey(k)] = vv
	}

	body, keep, err := readResponseBody(r, req, headers, proto, code)
	if err != nil {
		return nil, false, err
	}

	resp := &Response{
		StatusCode: code,
		Status:     strings.TrimSpace(fmt.Sprintf("%d %s", code, statusText)),
		Proto:      proto,
		Header:     headers,
		Body:       body,
		Request:    req,
	}
	return resp, keep, nil
}

func parseStatusLine(line string) (string, int, string, error) {
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 {
		return "", 0, "", errors.New("bad status line")
	}
	proto := parts[0]
	code, err := strconv.Atoi(parts[1])
	if err != nil {
		return "", 0, "", err
	}
	statusText := ""
	if len(parts) > 2 {
		statusText = parts[2]
	}
	return proto, code, statusText, nil
}

func readResponseBody(r *bufio.Reader, req *Request, headers Header, proto string, code int) ([]byte, bool, error) {
	if shouldHaveNoBody(req, code) {
		return nil, canKeepAlive(headers, proto, true), nil
	}
	if isChunked(headers) {
		b, err := readChunked(r)
		return b, canKeepAlive(headers, proto, true), err
	}
	if cl := headers.Get("Content-Length"); cl != "" {
		n, err := strconv.ParseInt(strings.TrimSpace(cl), 10, 64)
		if err != nil || n < 0 {
			return nil, false, errors.New("invalid content-length")
		}
		b := make([]byte, n)
		_, err = io.ReadFull(r, b)
		return b, canKeepAlive(headers, proto, true), err
	}
	b, err := io.ReadAll(r)
	return b, false, err
}

func shouldHaveNoBody(req *Request, code int) bool {
	if req != nil && strings.EqualFold(req.Method, "HEAD") {
		return true
	}
	if code >= 100 && code < 200 {
		return true
	}
	switch code {
	case 204, 304:
		return true
	default:
		return false
	}
}

func isChunked(headers Header) bool {
	te := strings.ToLower(headers.Get("Transfer-Encoding"))
	return strings.Contains(te, "chunked")
}

func readChunked(r *bufio.Reader) ([]byte, error) {
	tp := textproto.NewReader(r)
	var out []byte
	for {
		line, err := tp.ReadLine()
		if err != nil {
			return nil, err
		}
		line = strings.TrimSpace(line)
		if i := strings.IndexByte(line, ';'); i >= 0 {
			line = line[:i]
		}
		if line == "" {
			continue
		}
		sz, err := strconv.ParseInt(line, 16, 64)
		if err != nil {
			return nil, err
		}
		if sz == 0 {
			_, _ = tp.ReadMIMEHeader()
			break
		}
		buf := make([]byte, sz)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, buf...)
		if _, err := r.ReadByte(); err != nil {
			return nil, err
		}
		if _, err := r.ReadByte(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func canKeepAlive(headers Header, proto string, bodyRead bool) bool {
	if !bodyRead {
		return false
	}
	conn := strings.ToLower(headers.Get("Connection"))
	if strings.Contains(conn, "close") {
		return false
	}
	if strings.HasPrefix(proto, "HTTP/1.0") {
		return strings.Contains(conn, "keep-alive")
	}
	return true
}

func requestAddress(req *Request) (addr string, useTLS bool, hostHeader string, err error) {
	if req.URL == nil {
		return "", false, "", errors.New("nil url")
	}
	scheme := strings.ToLower(req.URL.Scheme)
	switch scheme {
	case "http", "":
		useTLS = false
	case "https":
		useTLS = true
	default:
		return "", false, "", fmt.Errorf("unsupported scheme: %s", scheme)
	}
	host := req.URL.Host
	if host == "" {
		return "", false, "", errors.New("missing host")
	}
	port := ""
	if h, p, e := net.SplitHostPort(host); e == nil {
		host = h
		port = p
	}
	if port == "" {
		if useTLS {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr = net.JoinHostPort(host, port)
	hostHeader = req.URL.Host
	if req.Host != "" {
		hostHeader = req.Host
	}
	return addr, useTLS, hostHeader, nil
}

func poolKey(useTLS bool, addr string) string {
	if useTLS {
		return "tls://" + addr
	}
	return "tcp://" + addr
}

func deadlineFromContext(ctx context.Context, fallback time.Duration) time.Time {
	if ctx == nil {
		if fallback <= 0 {
			return time.Time{}
		}
		return time.Now().Add(fallback)
	}
	if deadline, ok := ctx.Deadline(); ok {
		return deadline
	}
	if fallback <= 0 {
		return time.Time{}
	}
	return time.Now().Add(fallback)
}
