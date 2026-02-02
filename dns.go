package okhttp

import (
	"context"
	"errors"
	"net"
	"strings"
)

// DNSResolver allows customizing the DNS lookup process.
type DNSResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// IPv4OnlyResolver wraps another resolver and filters out non-IPv4 addresses.
type IPv4OnlyResolver struct {
	Base DNSResolver
}

func (r IPv4OnlyResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	resolver := r.Base
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	addrs, err := resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	out := make([]net.IPAddr, 0, len(addrs))
	seen := make(map[string]bool, len(addrs))
	for _, addr := range addrs {
		ip4 := addr.IP.To4()
		if ip4 == nil {
			continue
		}
		key := ip4.String()
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, net.IPAddr{IP: ip4})
	}
	if len(out) == 0 {
		return nil, errors.New("no IPv4 addresses")
	}
	return out, nil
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
