package okhttp

import (
	"context"
	"net"
	"testing"
)

type testResolver struct {
	addrs []net.IPAddr
	err   error
}

func (t testResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return t.addrs, t.err
}

func TestIPv4OnlyResolverFilters(t *testing.T) {
	resolver := IPv4OnlyResolver{Base: testResolver{addrs: []net.IPAddr{
		{IP: net.ParseIP("2001:db8::1")},
		{IP: net.ParseIP("127.0.0.1")},
		{IP: net.ParseIP("::ffff:127.0.0.1")},
		{IP: net.ParseIP("::1")},
	}}}
	addrs, err := resolver.LookupIPAddr(context.Background(), "example.com")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(addrs) != 1 || addrs[0].IP.To4() == nil {
		t.Fatalf("expected single IPv4, got %v", addrs)
	}
}

func TestIPv4OnlyResolverNoIPv4(t *testing.T) {
	resolver := IPv4OnlyResolver{Base: testResolver{addrs: []net.IPAddr{
		{IP: net.ParseIP("2001:db8::1")},
	}}}
	_, err := resolver.LookupIPAddr(context.Background(), "example.com")
	if err == nil {
		t.Fatalf("expected error for no IPv4")
	}
}
