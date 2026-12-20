package service

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"flowmusic2api/internal/config"
)

const defaultChromeUserAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"

type errorRoundTripper struct {
	err error
}

func (e errorRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, e.err
}

// redactProxyForLog strips userinfo (credentials/session params) from a proxy URL
// before including it in error messages.
func redactProxyForLog(raw string) string {
	if parsed, err := url.Parse(strings.TrimSpace(raw)); err == nil && parsed.Host != "" {
		if parsed.User != nil {
			parsed.User = url.User("REDACTED")
		}
		return parsed.String()
	}
	if at := strings.LastIndex(raw, "@"); at >= 0 {
		return "REDACTED@" + raw[at+1:]
	}
	return "<invalid-proxy>"
}

// ParseAndValidateProxyURL validates a proxy URL and enforces fail-closed behavior.
// When strict is true, an empty proxy URL is rejected. A non-empty malformed proxy
// URL is ALWAYS rejected rather than silently falling back to direct host egress.
func ParseAndValidateProxyURL(proxyURL string, strict bool) (*url.URL, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		if strict {
			return nil, fmt.Errorf("strict proxy mode requires a configured proxy_url (refusing direct host egress)")
		}
		return nil, nil
	}
	parsed, err := url.Parse(proxyURL)
	if err != nil {
		reason := err.Error()
		if ue, ok := err.(*url.Error); ok && ue.Err != nil {
			reason = ue.Err.Error()
		}
		return nil, fmt.Errorf("invalid proxy_url (%s): %s", redactProxyForLog(proxyURL), reason)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("unsupported proxy_url scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return nil, fmt.Errorf("invalid proxy_url (%s): missing host", redactProxyForLog(proxyURL))
	}
	return parsed, nil
}

func newPooledTransport(cfg config.Config, proxyURL string) (*http.Transport, error) {
	parsed, err := ParseAndValidateProxyURL(proxyURL, cfg.StrictProxy)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   128,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: cfg.TLSInsecureSkipVerify,
		},
		ResponseHeaderTimeout: cfg.UpstreamTimeout,
	}
	if parsed != nil {
		transport.Proxy = http.ProxyURL(parsed)
	} else if !cfg.StrictProxy {
		transport.Proxy = http.ProxyFromEnvironment
	}
	return transport, nil
}

func NewHTTPClientStrict(cfg config.Config, proxyURL string) (*http.Client, error) {
	transport, err := newPooledTransport(cfg, proxyURL)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout:   cfg.UpstreamTimeout,
		Transport: transport,
	}, nil
}

func NewHTTPClient(cfg config.Config, proxyURL string) *http.Client {
	client, err := NewHTTPClientStrict(cfg, proxyURL)
	if err != nil {
		return &http.Client{
			Timeout:   cfg.UpstreamTimeout,
			Transport: errorRoundTripper{err: err},
		}
	}
	return client
}
