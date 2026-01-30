package okhttp

import (
	"context"
	"net"
	"strings"
)

// DNSResolver allows customizing the DNS lookup process.
type DNSResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

func (c *Client) lookupIPAddr(ctx context.Context, req *Request, host string) ([]net.IPAddr, error) {
	listener := listenerFrom(req)
	listener.DnsStart(req, host)
	var addrs []net.IPAddr
	var err error
	if c != nil && c.resolver != nil {
		addrs, err = c.resolver.LookupIPAddr(ctx, host)
	} else {
		addrs, err = net.DefaultResolver.LookupIPAddr(ctx, host)
	}
	listener.DnsEnd(req, host, addrs, err)
	return addrs, err
}

func isIPLiteral(host string) bool {
	if host == "" {
		return false
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	}
	if i := strings.LastIndex(host, "%"); i >= 0 {
		host = host[:i]
	}
	return net.ParseIP(host) != nil
}
