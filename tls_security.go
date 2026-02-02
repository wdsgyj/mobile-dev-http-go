package okhttp

import (
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// HostnameVerifier performs extra hostname checks after the TLS handshake.
type HostnameVerifier interface {
	Verify(host string, state *tls.ConnectionState) error
}

// HostnameVerifierFunc adapts a function to a HostnameVerifier.
type HostnameVerifierFunc func(host string, state *tls.ConnectionState) error

func (f HostnameVerifierFunc) Verify(host string, state *tls.ConnectionState) error {
	return f(host, state)
}

// DefaultHostnameVerifier verifies the host against the leaf certificate.
var DefaultHostnameVerifier HostnameVerifier = HostnameVerifierFunc(func(host string, state *tls.ConnectionState) error {
	if state == nil || len(state.PeerCertificates) == 0 {
		return errors.New("no peer certificates")
	}
	return state.PeerCertificates[0].VerifyHostname(host)
})

// CertificatePinner verifies the peer's certificate public key pins.
type CertificatePinner struct {
	pins []pinEntry
}

type pinEntry struct {
	pattern string
	algo    string
	hash    []byte
	raw     string
}

// NewCertificatePinner builds a pinner from a map of host patterns to pins.
// Pin strings must be in the form "sha256/<base64>" or "sha1/<base64>".
func NewCertificatePinner(pins map[string][]string) (*CertificatePinner, error) {
	if len(pins) == 0 {
		return &CertificatePinner{}, nil
	}
	var entries []pinEntry
	for pattern, vals := range pins {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		for _, v := range vals {
			entry, err := parsePin(pattern, v)
			if err != nil {
				return nil, err
			}
			entries = append(entries, entry)
		}
	}
	return &CertificatePinner{pins: entries}, nil
}

// Check verifies that at least one certificate in the chain matches a pin for the host.
func (p *CertificatePinner) Check(host string, state *tls.ConnectionState) error {
	if p == nil || len(p.pins) == 0 {
		return nil
	}
	host = strings.ToLower(hostOnly(host))
	if host == "" {
		return errors.New("empty host")
	}
	if state == nil || len(state.PeerCertificates) == 0 {
		return errors.New("no peer certificates")
	}
	matches := p.matchingPins(host)
	if len(matches) == 0 {
		return nil
	}
	for _, cert := range state.PeerCertificates {
		if cert == nil {
			continue
		}
		spki := cert.RawSubjectPublicKeyInfo
		var sha256Sum []byte
		var sha1Sum []byte
		for _, pin := range matches {
			switch pin.algo {
			case "sha256":
				if sha256Sum == nil {
					sum := sha256.Sum256(spki)
					sha256Sum = sum[:]
				}
				if bytesEqual(sha256Sum, pin.hash) {
					return nil
				}
			case "sha1":
				if sha1Sum == nil {
					sum := sha1.Sum(spki)
					sha1Sum = sum[:]
				}
				if bytesEqual(sha1Sum, pin.hash) {
					return nil
				}
			}
		}
	}
	return &PinError{Host: host, Pins: pinsForError(matches)}
}

// PinError indicates that certificate pinning failed.
type PinError struct {
	Host string
	Pins []string
}

func (e *PinError) Error() string {
	return fmt.Sprintf("certificate pinning failure for %s", e.Host)
}

func parsePin(pattern, value string) (pinEntry, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return pinEntry{}, errors.New("empty pin")
	}
	parts := strings.SplitN(value, "/", 2)
	if len(parts) != 2 {
		return pinEntry{}, fmt.Errorf("invalid pin: %s", value)
	}
	algo := strings.ToLower(strings.TrimSpace(parts[0]))
	raw := strings.TrimSpace(parts[1])
	if algo != "sha256" && algo != "sha1" {
		return pinEntry{}, fmt.Errorf("unsupported pin algo: %s", algo)
	}
	sum, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return pinEntry{}, err
	}
	return pinEntry{pattern: strings.ToLower(pattern), algo: algo, hash: sum, raw: value}, nil
}

func (p *CertificatePinner) matchingPins(host string) []pinEntry {
	if p == nil {
		return nil
	}
	var out []pinEntry
	for _, pin := range p.pins {
		if matchHost(pin.pattern, host) {
			out = append(out, pin)
		}
	}
	return out
}

func matchHost(pattern, host string) bool {
	pattern = strings.ToLower(pattern)
	host = strings.ToLower(host)
	if pattern == host {
		return true
	}
	if strings.HasPrefix(pattern, "*.") {
		suffix := strings.TrimPrefix(pattern, "*.")
		if suffix == "" {
			return false
		}
		if !strings.HasSuffix(host, suffix) {
			return false
		}
		prefix := strings.TrimSuffix(host, suffix)
		prefix = strings.TrimSuffix(prefix, ".")
		return prefix != "" && !strings.Contains(prefix, ".")
	}
	return false
}

func pinsForError(pins []pinEntry) []string {
	out := make([]string, 0, len(pins))
	for _, pin := range pins {
		out = append(out, pin.raw)
	}
	return out
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *Client) verifyTLS(host string, state *tls.ConnectionState) error {
	if c == nil {
		return nil
	}
	if c.hostnameVerifier != nil {
		if err := c.hostnameVerifier.Verify(host, state); err != nil {
			return err
		}
	}
	if c.certificatePinner != nil {
		if err := c.certificatePinner.Check(host, state); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) verifyCoalesced(host string, state *tls.ConnectionState) error {
	if c == nil {
		return nil
	}
	if c.hostnameVerifier != nil {
		if err := c.hostnameVerifier.Verify(host, state); err != nil {
			return err
		}
	} else {
		cfg := c.tlsConfig
		if cfg == nil || !cfg.InsecureSkipVerify {
			if err := DefaultHostnameVerifier.Verify(host, state); err != nil {
				return err
			}
		} else {
			return errors.New("insecure tls config")
		}
	}
	if c.certificatePinner != nil {
		if err := c.certificatePinner.Check(host, state); err != nil {
			return err
		}
	}
	return nil
}
