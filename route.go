package okhttp

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
)

type Address struct {
	Scheme   string
	Host     string
	Port     string
	ProxyURL *url.URL
}

func (a Address) key() string {
	base := a.Scheme + "://" + net.JoinHostPort(a.Host, a.Port)
	if a.ProxyURL == nil {
		return base
	}
	return base + "|proxy=" + strings.ToLower(a.ProxyURL.Scheme) + "://" + a.ProxyURL.Host
}

type Route struct {
	Addr       Address
	ProxyURL   *url.URL
	SocketAddr string
	IP         net.IP
}

func (r Route) key() string {
	key := r.Addr.key()
	if r.SocketAddr != "" {
		key += "|sock=" + r.SocketAddr
	}
	if r.ProxyURL != nil && r.ProxyURL.User != nil {
		key += "|proxyuser=" + r.ProxyURL.User.Username()
	}
	return key
}

type routeDatabase struct {
	mu     sync.Mutex
	failed map[string]struct{}
}

func newRouteDatabase() *routeDatabase {
	return &routeDatabase{failed: make(map[string]struct{})}
}

func (d *routeDatabase) failedRoute(route Route) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.failed[route.key()] = struct{}{}
	d.mu.Unlock()
}

func (d *routeDatabase) connected(route Route) {
	if d == nil {
		return
	}
	d.mu.Lock()
	delete(d.failed, route.key())
	d.mu.Unlock()
}

func (d *routeDatabase) shouldPostpone(route Route) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	_, ok := d.failed[route.key()]
	d.mu.Unlock()
	return ok
}

func (c *Client) selectRoutes(ctx context.Context, req *Request, addr Address, proxyURL *url.URL) ([]Route, error) {
	routes, err := c.buildRoutes(ctx, req, addr, proxyURL)
	if err != nil {
		return nil, err
	}
	if c.routeDB == nil {
		return routes, nil
	}
	ordered := make([]Route, 0, len(routes))
	for _, r := range routes {
		if !c.routeDB.shouldPostpone(r) {
			ordered = append(ordered, r)
		}
	}
	for _, r := range routes {
		if c.routeDB.shouldPostpone(r) {
			ordered = append(ordered, r)
		}
	}
	return ordered, nil
}

func (c *Client) buildRoutes(ctx context.Context, req *Request, addr Address, proxyURL *url.URL) ([]Route, error) {
	if addr.Host == "" || addr.Port == "" {
		return nil, errors.New("missing host or port")
	}
	if proxyURL != nil {
		proxyHost, proxyPort, err := splitHostPort(proxyURL.Host, "80")
		if err != nil {
			return nil, err
		}
		ips, err := c.resolveHost(ctx, req, proxyHost)
		if err != nil {
			return nil, err
		}
		routes := make([]Route, 0, len(ips))
		for _, ip := range ips {
			socketAddr := net.JoinHostPort(ip.IP.String(), proxyPort)
			routes = append(routes, Route{
				Addr:       addr,
				ProxyURL:   proxyURL,
				SocketAddr: socketAddr,
				IP:         ip.IP,
			})
		}
		return routes, nil
	}
	ips, err := c.resolveHost(ctx, req, addr.Host)
	if err != nil {
		return nil, err
	}
	routes := make([]Route, 0, len(ips))
	for _, ip := range ips {
		socketAddr := net.JoinHostPort(ip.IP.String(), addr.Port)
		routes = append(routes, Route{
			Addr:       addr,
			SocketAddr: socketAddr,
			IP:         ip.IP,
		})
	}
	return routes, nil
}

func (c *Client) resolveHost(ctx context.Context, req *Request, host string) ([]net.IPAddr, error) {
	if isIPLiteral(host) {
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
		}
		if i := strings.LastIndex(host, "%"); i >= 0 {
			host = host[:i]
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return nil, errors.New("invalid ip literal")
		}
		return []net.IPAddr{{IP: ip}}, nil
	}
	return c.lookupIPAddr(ctx, req, host)
}

func splitHostPort(hostport, defaultPort string) (string, string, error) {
	if hostport == "" {
		return "", "", errors.New("empty host")
	}
	if h, p, err := net.SplitHostPort(hostport); err == nil {
		return h, p, nil
	}
	host := hostport
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	}
	if defaultPort == "" {
		return "", "", errors.New("missing port")
	}
	return host, defaultPort, nil
}

func sameProxyURL(a, b *url.URL) bool {
	if a == nil || b == nil {
		return a == b
	}
	if !strings.EqualFold(a.Scheme, b.Scheme) {
		return false
	}
	if !strings.EqualFold(a.Host, b.Host) {
		return false
	}
	ua := ""
	ub := ""
	if a.User != nil {
		ua = a.User.String()
	}
	if b.User != nil {
		ub = b.User.String()
	}
	return ua == ub
}
