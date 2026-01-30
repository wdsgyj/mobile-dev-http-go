package okhttp

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"net/url"
	"strings"
	"time"
)

func (c *Client) proxyFor(req *Request) (*url.URL, error) {
	if c.proxyURL == nil {
		return nil, nil
	}
	if c.proxyURL.Scheme == "" {
		return nil, errors.New("proxy URL missing scheme")
	}
	return c.proxyURL, nil
}

func connectProxy(ctx context.Context, conn net.Conn, req *Request, proxyURL *url.URL) error {
	target := req.URL.Host
	if !strings.Contains(target, ":") {
		if strings.EqualFold(req.URL.Scheme, "https") {
			target = net.JoinHostPort(target, "443")
		} else {
			target = net.JoinHostPort(target, "80")
		}
	}
	deadline := deadlineFromContext(ctx, 0)
	if !deadline.IsZero() {
		_ = conn.SetDeadline(deadline)
	}
	bw := bufio.NewWriter(conn)
	if _, err := fmt.Fprintf(bw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target); err != nil {
		return err
	}
	if auth := proxyAuthorization(proxyURL); auth != "" {
		if _, err := fmt.Fprintf(bw, "Proxy-Authorization: %s\r\n", auth); err != nil {
			return err
		}
	}
	if _, err := bw.WriteString("\r\n"); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	br := bufio.NewReader(conn)
	tp := textproto.NewReader(br)
	line, err := tp.ReadLine()
	if err != nil {
		return err
	}
	_, code, _, err := parseStatusLine(line)
	if err != nil {
		return err
	}
	_, _ = tp.ReadMIMEHeader()
	if code/100 != 2 {
		return fmt.Errorf("proxy connect failed: %d", code)
	}
	_ = conn.SetDeadline(time.Time{})
	return nil
}

func proxyAuthorization(u *url.URL) string {
	if u == nil || u.User == nil {
		return ""
	}
	user := u.User.Username()
	pass, _ := u.User.Password()
	if user == "" {
		return ""
	}
	token := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
	return "Basic " + token
}
