package okhttp

import (
	"crypto/tls"
	"net/url"
	"time"
)

type Options struct {
	Timeout              time.Duration
	TLSConfig            *tls.Config
	ConnPool             ConnPoolConfig
	Cache                Cache
	Retry                RetryConfig
	Redirect             RedirectConfig
	Interceptors         []Interceptor
	ProxyURL             string
	EnableH2C            bool
	Resolver             DNSResolver
	UserAgent            string
	EventListenerFactory EventListenerFactory
	Authenticator        Authenticator
	ProxyAuthenticator   Authenticator
	MaxFollowUps         int
	HostnameVerifier     HostnameVerifier
	CertificatePinner    *CertificatePinner
}

type ConnPoolConfig struct {
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	IdleConnTimeout     time.Duration
	DialTimeout         time.Duration
	KeepAlive           time.Duration
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration
	TLSHandshakeTimeout time.Duration
}

func (c ConnPoolConfig) withDefaults() ConnPoolConfig {
	out := c
	if out.MaxIdleConns == 0 {
		out.MaxIdleConns = 100
	}
	if out.MaxIdleConnsPerHost == 0 {
		out.MaxIdleConnsPerHost = 10
	}
	if out.IdleConnTimeout == 0 {
		out.IdleConnTimeout = 90 * time.Second
	}
	if out.DialTimeout == 0 {
		out.DialTimeout = 30 * time.Second
	}
	if out.KeepAlive == 0 {
		out.KeepAlive = 30 * time.Second
	}
	if out.ReadTimeout == 0 {
		out.ReadTimeout = 30 * time.Second
	}
	if out.WriteTimeout == 0 {
		out.WriteTimeout = 30 * time.Second
	}
	if out.TLSHandshakeTimeout == 0 {
		out.TLSHandshakeTimeout = 10 * time.Second
	}
	return out
}

func (o Options) withDefaults() Options {
	out := o
	if out.Timeout == 0 {
		out.Timeout = 30 * time.Second
	}
	if out.UserAgent == "" {
		out.UserAgent = "okhttp-go"
	}
	if out.MaxFollowUps == 0 {
		out.MaxFollowUps = 20
	}
	out.ConnPool = out.ConnPool.withDefaults()
	out.Retry = out.Retry.withDefaults()
	out.Redirect = out.Redirect.withDefaults()
	return out
}

func NewClient(opts Options) *Client {
	opts = opts.withDefaults()
	var proxyURL *url.URL
	var proxyErr error
	if opts.ProxyURL != "" {
		proxyURL, proxyErr = url.Parse(opts.ProxyURL)
	}
	return &Client{
		interceptors:         append([]Interceptor(nil), opts.Interceptors...),
		retry:                opts.Retry,
		redirect:             opts.Redirect,
		cache:                opts.Cache,
		timeout:              opts.Timeout,
		tlsConfig:            opts.TLSConfig,
		pool:                 newConnPool(opts.ConnPool),
		cfg:                  opts.ConnPool,
		proxyURL:             proxyURL,
		proxyErr:             proxyErr,
		h2pool:               newH2Pool(),
		enableH2C:            opts.EnableH2C,
		resolver:             opts.Resolver,
		userAgent:            opts.UserAgent,
		eventListenerFactory: opts.EventListenerFactory,
		authenticator:        opts.Authenticator,
		proxyAuthenticator:   opts.ProxyAuthenticator,
		maxFollowUps:         opts.MaxFollowUps,
		hostnameVerifier:     opts.HostnameVerifier,
		certificatePinner:    opts.CertificatePinner,
		routeDB:              newRouteDatabase(),
	}
}
