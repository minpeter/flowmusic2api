package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/store"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"golang.org/x/sync/singleflight"
)

type s3ClientKey struct {
	endpointHost   string
	region         string
	accessKey      string
	secretKey      string
	proxyURL       string
	secure         bool
	forcePathStyle bool
}

type Cache struct {
	cfg        config.Config
	store      *store.Store
	httpClient *http.Client

	clientMu     sync.RWMutex
	proxyClients map[string]*http.Client

	s3Mu      sync.RWMutex
	s3Clients map[s3ClientKey]*minio.Client

	allowLoopback atomic.Bool

	sf singleflight.Group
}

const maxCacheBytes int64 = 1024 * 1024 * 1024
const cacheHealthcheckContent = "flowmusic2api cache healthcheck\n"

// AllowLoopbackForTesting opts this Cache instance into allowing loopback URLs
// and dials (e.g. httptest.NewServer on 127.0.0.1). Production code must never
// call this method.
func (c *Cache) AllowLoopbackForTesting() {
	if c != nil {
		c.allowLoopback.Store(true)
	}
}

func NewCache(cfg config.Config, db *store.Store, httpClient *http.Client) *Cache {
	c := &Cache{
		cfg:          cfg,
		store:        db,
		proxyClients: make(map[string]*http.Client),
		s3Clients:    make(map[s3ClientKey]*minio.Client),
	}
	c.allowLoopback.Store(cfg.AllowLoopbackMedia)
	if httpClient != nil {
		cloned := *httpClient
		// Never enforce a whole-body http.Client.Timeout on media caching; large
		// downloads rely on ResponseHeaderTimeout + bounded idle read timeout.
		cloned.Timeout = 0
		cloned.CheckRedirect = c.mediaCheckRedirect
		if tr, ok := cloned.Transport.(*http.Transport); ok && tr != nil {
			trClone := tr.Clone()
			if trClone.ResponseHeaderTimeout == 0 && cfg.UpstreamTimeout > 0 {
				trClone.ResponseHeaderTimeout = cfg.UpstreamTimeout
			}
			if trClone.Proxy == nil {
				trClone.DialContext = c.safeDialContext()
			}
			cloned.Transport = trClone
		} else if cloned.Transport == nil {
			cloned.Transport = &http.Transport{
				DialContext:           c.safeDialContext(),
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
		}
		c.httpClient = &cloned
	}
	return c
}

type cacheErrorRoundTripper struct {
	err error
}

func (e cacheErrorRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, e.err
}

func redactCacheProxy(raw string) string {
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

func parseCacheProxyURL(proxyURL string, strict bool) (*url.URL, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		if strict {
			return nil, fmt.Errorf("strict proxy mode requires a configured proxy_url (refusing direct media egress)")
		}
		return nil, nil
	}
	parsed, err := url.Parse(proxyURL)
	if err != nil {
		reason := err.Error()
		if ue, ok := err.(*url.Error); ok && ue.Err != nil {
			reason = ue.Err.Error()
		}
		return nil, fmt.Errorf("invalid proxy_url (%s): %s", redactCacheProxy(proxyURL), reason)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("unsupported proxy_url scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return nil, fmt.Errorf("invalid proxy_url (%s): missing host", redactCacheProxy(proxyURL))
	}
	return parsed, nil
}

func (c *Cache) getMediaHTTPClient(proxyURL string) (*http.Client, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	parsed, err := parseCacheProxyURL(proxyURL, c.cfg.StrictProxy)
	if err != nil {
		return nil, err
	}
	if proxyURL == "" && c.httpClient != nil {
		return c.httpClient, nil
	}
	c.clientMu.RLock()
	if c.proxyClients != nil {
		if client, ok := c.proxyClients[proxyURL]; ok {
			c.clientMu.RUnlock()
			return client, nil
		}
	}
	c.clientMu.RUnlock()

	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	if c.proxyClients == nil {
		c.proxyClients = make(map[string]*http.Client)
	}
	if client, ok := c.proxyClients[proxyURL]; ok {
		return client, nil
	}
	client := c.newCacheHTTPClient(parsed)
	c.proxyClients[proxyURL] = client
	return client, nil
}

func (c *Cache) CloseIdleConnections() {
	if c == nil {
		return
	}
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	c.clientMu.RLock()
	for _, client := range c.proxyClients {
		if client != nil {
			client.CloseIdleConnections()
		}
	}
	c.clientMu.RUnlock()
}

func (c *Cache) CacheURL(ctx context.Context, sourceURL string) (domain.MediaRef, error) {
	return c.CacheURLWithProxy(ctx, sourceURL, "")
}

func (c *Cache) CacheURLWithProxy(ctx context.Context, sourceURL, accountProxyURL string) (domain.MediaRef, error) {
	sourceURL = strings.TrimSpace(sourceURL)
	ref := domain.MediaRef{OriginalURL: sourceURL, URL: sourceURL}
	if sourceURL == "" {
		return ref, nil
	}
	cacheCfg, err := c.store.GetCacheConfig(ctx)
	if err != nil || cacheCfg == nil || !cacheCfg.Enabled {
		return ref, err
	}
	proxyURL := c.resolveMediaProxyURL(ctx, accountProxyURL)
	sfKey := sourceURL + "|" + proxyURL + "|" + cacheCfg.StorageMode + "|" + cacheCfg.S3Endpoint + "|" + cacheCfg.S3Bucket + "|" + cacheCfg.S3Prefix + "|" + cacheCfg.BaseURL
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		opCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		defer cancel()
		return c.cacheURLDirect(opCtx, cancel, cacheCfg, sourceURL, proxyURL)
	})
	select {
	case <-ctx.Done():
		return ref, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return ref, res.Err
		}
		return res.Val.(domain.MediaRef), nil
	}
}

func (c *Cache) mediaIdleReadTimeout() time.Duration {
	if c.cfg.StreamIdleTimeout > 0 {
		return c.cfg.StreamIdleTimeout
	}
	if c.cfg.UpstreamTimeout > 0 {
		return c.cfg.UpstreamTimeout
	}
	return 90 * time.Second
}

type idleTimeoutReader struct {
	r        io.Reader
	timeout  time.Duration
	timer    *time.Timer
	timedOut atomic.Bool
}

func newIdleTimeoutReader(r io.Reader, timeout time.Duration, onTimeout func()) *idleTimeoutReader {
	ir := &idleTimeoutReader{r: r, timeout: timeout}
	if timeout > 0 && onTimeout != nil {
		ir.timer = time.AfterFunc(timeout, func() {
			ir.timedOut.Store(true)
			onTimeout()
		})
	}
	return ir
}

func (ir *idleTimeoutReader) Read(p []byte) (int, error) {
	n, err := ir.r.Read(p)
	if n > 0 && ir.timer != nil {
		if !ir.timedOut.Load() {
			ir.timer.Reset(ir.timeout)
		}
	}
	if err != nil && ir.timedOut.Load() {
		return n, fmt.Errorf("media download idle timeout after %s: %w", ir.timeout, err)
	}
	return n, err
}

func (ir *idleTimeoutReader) Stop() {
	if ir.timer != nil {
		ir.timer.Stop()
	}
}

func (c *Cache) resolveMediaProxyURL(ctx context.Context, accountProxyURL string) string {
	if c.store != nil {
		if proxyCfg, err := c.store.GetProxyConfig(ctx); err == nil && proxyCfg != nil {
			if proxyCfg.MediaProxyEnabled && strings.TrimSpace(proxyCfg.MediaProxyURL) != "" {
				return strings.TrimSpace(proxyCfg.MediaProxyURL)
			}
			if p := strings.TrimSpace(accountProxyURL); p != "" {
				return p
			}
			if proxyCfg.ProxyEnabled && strings.TrimSpace(proxyCfg.ProxyURL) != "" {
				return strings.TrimSpace(proxyCfg.ProxyURL)
			}
		}
	}
	if p := strings.TrimSpace(accountProxyURL); p != "" {
		return p
	}
	return strings.TrimSpace(c.cfg.DefaultProxyURL)
}

func (c *Cache) cacheURLDirect(ctx context.Context, cancel context.CancelFunc, cacheCfg *domain.CacheConfig, sourceURL, proxyURL string) (domain.MediaRef, error) {
	ref := domain.MediaRef{OriginalURL: sourceURL, URL: sourceURL}
	client, err := c.getMediaHTTPClient(proxyURL)
	if err != nil {
		return ref, err
	}
	if _, err := validateMediaURL(sourceURL, c.allowLoopback.Load()); err != nil {
		return ref, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sourceURL, nil)
	if err != nil {
		return ref, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return ref, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ref, fmt.Errorf("download media: HTTP %d", resp.StatusCode)
	}
	tmp, err := c.createTempFile()
	if err != nil {
		return ref, err
	}
	tmpPath := tmp.Name()
	closed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()
	closeTemp := func() error {
		if closed {
			return nil
		}
		closed = true
		return tmp.Close()
	}

	bodyReader := newIdleTimeoutReader(resp.Body, c.mediaIdleReadTimeout(), cancel)
	defer bodyReader.Stop()

	size, err := io.Copy(tmp, io.LimitReader(bodyReader, maxCacheBytes+1))
	if err != nil {
		return ref, err
	}
	if size > maxCacheBytes {
		return ref, fmt.Errorf("media exceeds cache size limit: %d bytes", maxCacheBytes)
	}
	contentType := resp.Header.Get("Content-Type")
	if contentType == "" {
		contentType, err = detectFileContentType(tmp)
		if err != nil {
			return ref, err
		}
	}
	ref.ContentType = contentType
	ref.Size = size
	ext := extensionFromURL(sourceURL, contentType)
	hash := sha256.Sum256([]byte(sourceURL + ":" + fmt.Sprint(size)))
	name := hex.EncodeToString(hash[:]) + ext

	switch strings.ToLower(strings.TrimSpace(cacheCfg.StorageMode)) {
	case "s3", "r2":
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return ref, err
		}
		return c.uploadS3(ctx, cacheCfg, name, contentType, tmp, size, ref)
	default:
		if err := closeTemp(); err != nil {
			return ref, err
		}
		return c.saveLocal(cacheCfg, name, tmpPath, ref)
	}
}

// CacheBytes persists in-memory media bytes (such as decoded Base64 stem M4A files)
// into local cache or configured S3/R2 storage and returns a MediaRef with playable URL.
func (c *Cache) CacheBytes(ctx context.Context, keyHint, ext, contentType string, data []byte) (domain.MediaRef, error) {
	ref := domain.MediaRef{
		ContentType: contentType,
		Size:        int64(len(data)),
	}
	if len(data) == 0 {
		return ref, fmt.Errorf("empty media payload")
	}
	if int64(len(data)) > maxCacheBytes {
		return ref, fmt.Errorf("media exceeds cache size limit: %d bytes", maxCacheBytes)
	}
	if contentType == "" {
		contentType = http.DetectContentType(data)
		ref.ContentType = contentType
	}
	if ext == "" {
		ext = extensionFromURL(keyHint, contentType)
	}
	if !strings.HasPrefix(ext, ".") {
		ext = "." + ext
	}
	var cacheCfg *domain.CacheConfig
	if c.store != nil {
		var err error
		cacheCfg, err = c.store.GetCacheConfig(ctx)
		if err != nil {
			return ref, err
		}
		if cacheCfg == nil || !cacheCfg.Enabled {
			return ref, fmt.Errorf("media cache is disabled")
		}
	}
	if cacheCfg == nil {
		cacheCfg = &domain.CacheConfig{
			Enabled:     true,
			StorageMode: "local",
			BaseURL:     c.cfg.CacheBaseURL,
		}
	}
	sum := sha256.Sum256(append([]byte(keyHint+":"), data...))
	name := hex.EncodeToString(sum[:]) + ext
	switch strings.ToLower(strings.TrimSpace(cacheCfg.StorageMode)) {
	case "s3", "r2":
		return c.uploadS3(ctx, cacheCfg, name, contentType, bytes.NewReader(data), int64(len(data)), ref)
	default:
		tmp, err := c.createTempFile()
		if err != nil {
			return ref, err
		}
		tmpPath := tmp.Name()
		if _, err := tmp.Write(data); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return ref, err
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmpPath)
			return ref, err
		}
		defer os.Remove(tmpPath)
		return c.saveLocal(cacheCfg, name, tmpPath, ref)
	}
}

func (c *Cache) createTempFile() (*os.File, error) {
	dir := strings.TrimSpace(c.cfg.CacheDir)
	if dir == "" {
		return os.CreateTemp("", "flowmusic-cache-*")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return os.CreateTemp(dir, ".flowmusic-cache-*")
}

func detectFileContentType(file *os.File) (string, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	var header [512]byte
	n, err := file.Read(header[:])
	if err != nil && err != io.EOF {
		return "", err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	return http.DetectContentType(header[:n]), nil
}

func (c *Cache) saveLocal(cacheCfg *domain.CacheConfig, name, tmpPath string, ref domain.MediaRef) (domain.MediaRef, error) {
	if err := os.MkdirAll(c.cfg.CacheDir, 0o755); err != nil {
		return ref, err
	}
	fullPath := filepath.Join(c.cfg.CacheDir, name)
	if err := replaceFile(tmpPath, fullPath); err != nil {
		return ref, err
	}
	baseURL := strings.TrimRight(firstNonEmpty(cacheCfg.BaseURL, cacheCfg.S3PublicBaseURL), "/")
	if baseURL != "" {
		ref.URL = baseURL + "/tmp/" + url.PathEscape(name)
	} else {
		ref.URL = "/tmp/" + url.PathEscape(name)
	}
	ref.LocalURL = ref.URL
	return ref, nil
}

func (c *Cache) TestConfig(ctx context.Context, cacheCfg *domain.CacheConfig) (domain.MediaRef, error) {
	ref := domain.MediaRef{ContentType: "text/plain; charset=utf-8", Size: int64(len(cacheHealthcheckContent))}
	if cacheCfg == nil {
		return ref, fmt.Errorf("cache config is nil")
	}
	switch strings.ToLower(strings.TrimSpace(cacheCfg.StorageMode)) {
	case "s3", "r2":
		client, bucket, err := c.s3Client(ctx, cacheCfg)
		if err != nil {
			return ref, err
		}
		objectName := s3ObjectName(cacheCfg, path.Join(".flowmusic2api-healthcheck", fmt.Sprintf("healthcheck-%d.txt", time.Now().UnixNano())))
		_, err = client.PutObject(ctx, bucket, objectName, bytes.NewReader([]byte(cacheHealthcheckContent)), int64(len(cacheHealthcheckContent)), minio.PutObjectOptions{ContentType: ref.ContentType})
		if err != nil {
			return ref, err
		}
		defer func() {
			_ = client.RemoveObject(context.Background(), bucket, objectName, minio.RemoveObjectOptions{})
		}()
		ref.OriginalURL = objectName
		publicBase := objectStoragePublicBase(cacheCfg)
		if publicBase != "" {
			ref.URL = publicBase + "/" + pathEscapeSegments(objectName)
		} else {
			presigned, err := client.PresignedGetObject(ctx, bucket, objectName, c.cfg.StoragePresignDuration, nil)
			if err != nil {
				return ref, err
			}
			ref.URL = presigned.String()
		}
		ref.LocalURL = ref.URL
		return ref, nil
	default:
		tmp, err := c.createHealthcheckFile()
		if err != nil {
			return ref, err
		}
		tmpPath := tmp.Name()
		if _, err := tmp.WriteString(cacheHealthcheckContent); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return ref, err
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmpPath)
			return ref, err
		}
		ref.OriginalURL = tmpPath
		name := filepath.Base(tmpPath)
		baseURL := strings.TrimRight(firstNonEmpty(cacheCfg.BaseURL, cacheCfg.S3PublicBaseURL), "/")
		if baseURL != "" {
			ref.URL = baseURL + "/tmp/" + url.PathEscape(name)
		} else {
			ref.URL = "/tmp/" + url.PathEscape(name)
		}
		ref.LocalURL = ref.URL
		return ref, nil
	}
}

func (c *Cache) createHealthcheckFile() (*os.File, error) {
	dir := strings.TrimSpace(c.cfg.CacheDir)
	if dir == "" {
		return os.CreateTemp("", ".flowmusic2api-healthcheck-*.txt")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return os.CreateTemp(dir, ".flowmusic2api-healthcheck-*.txt")
}

func replaceFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	source, err := os.Open(src)
	if err != nil {
		return err
	}
	defer source.Close()
	target, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(target, source)
	closeErr := target.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func (c *Cache) uploadS3(ctx context.Context, cacheCfg *domain.CacheConfig, name, contentType string, body io.Reader, size int64, ref domain.MediaRef) (domain.MediaRef, error) {
	client, bucket, err := c.s3Client(ctx, cacheCfg)
	if err != nil {
		return ref, err
	}
	objectName := s3ObjectName(cacheCfg, name)
	_, err = client.PutObject(ctx, bucket, objectName, body, size, minio.PutObjectOptions{ContentType: contentType})
	if err != nil {
		return ref, err
	}
	publicBase := objectStoragePublicBase(cacheCfg)
	if publicBase != "" {
		ref.URL = publicBase + "/" + pathEscapeSegments(objectName)
	} else {
		presigned, err := client.PresignedGetObject(ctx, bucket, objectName, c.cfg.StoragePresignDuration, nil)
		if err != nil {
			return ref, err
		}
		ref.URL = presigned.String()
	}
	ref.LocalURL = ref.URL
	return ref, nil
}

func (c *Cache) s3Client(ctx context.Context, cacheCfg *domain.CacheConfig) (*minio.Client, string, error) {
	endpoint := strings.TrimSpace(cacheCfg.S3Endpoint)
	bucket := strings.TrimSpace(cacheCfg.S3Bucket)
	if endpoint == "" || bucket == "" {
		return nil, "", fmt.Errorf("S3/R2 endpoint and bucket are required")
	}
	endpointHost, secure, err := normalizeS3Endpoint(endpoint, cacheCfg.S3UseSSL)
	if err != nil {
		return nil, "", err
	}
	proxyURL := c.effectiveS3ProxyURL(ctx)
	key := s3ClientKey{
		endpointHost:   endpointHost,
		region:         cacheCfg.S3Region,
		accessKey:      cacheCfg.S3AccessKey,
		secretKey:      cacheCfg.S3SecretKey,
		proxyURL:       proxyURL,
		secure:         secure,
		forcePathStyle: cacheCfg.S3ForcePathStyle,
	}

	c.s3Mu.RLock()
	if c.s3Clients != nil {
		if existing, ok := c.s3Clients[key]; ok {
			c.s3Mu.RUnlock()
			return existing, bucket, nil
		}
	}
	c.s3Mu.RUnlock()

	c.s3Mu.Lock()
	defer c.s3Mu.Unlock()
	if c.s3Clients == nil {
		c.s3Clients = make(map[s3ClientKey]*minio.Client)
	}
	if existing, ok := c.s3Clients[key]; ok {
		return existing, bucket, nil
	}
	mediaClient, err := c.getMediaHTTPClient(proxyURL)
	if err != nil {
		return nil, "", err
	}
	client, err := minio.New(endpointHost, &minio.Options{
		Creds:        credentials.NewStaticV4(cacheCfg.S3AccessKey, cacheCfg.S3SecretKey, ""),
		Secure:       secure,
		Region:       cacheCfg.S3Region,
		BucketLookup: bucketLookup(cacheCfg.S3ForcePathStyle),
		Transport:    mediaClient.Transport,
	})
	if err != nil {
		return nil, "", err
	}
	c.s3Clients[key] = client
	return client, bucket, nil
}

func objectStoragePublicBase(cacheCfg *domain.CacheConfig) string {
	if cacheCfg == nil || strings.EqualFold(strings.TrimSpace(cacheCfg.StorageMode), "r2") {
		return ""
	}
	return strings.TrimRight(cacheCfg.S3PublicBaseURL, "/")
}

func s3ObjectName(cacheCfg *domain.CacheConfig, name string) string {
	objectName := strings.Trim(strings.TrimSpace(cacheCfg.S3Prefix), "/")
	if objectName != "" {
		objectName += "/"
	}
	return objectName + strings.TrimLeft(name, "/")
}

func (c *Cache) effectiveS3ProxyURL(ctx context.Context) string {
	proxyURL := strings.TrimSpace(c.cfg.DefaultProxyURL)
	if c.store != nil {
		if proxyCfg, err := c.store.GetProxyConfig(ctx); err == nil && proxyCfg != nil {
			if proxyCfg.MediaProxyEnabled && strings.TrimSpace(proxyCfg.MediaProxyURL) != "" {
				proxyURL = strings.TrimSpace(proxyCfg.MediaProxyURL)
			} else if proxyCfg.ProxyEnabled && strings.TrimSpace(proxyCfg.ProxyURL) != "" {
				proxyURL = strings.TrimSpace(proxyCfg.ProxyURL)
			}
		}
	}
	return proxyURL
}

func (c *Cache) s3Transport(ctx context.Context) http.RoundTripper {
	client, err := c.getMediaHTTPClient(c.effectiveS3ProxyURL(ctx))
	if err != nil {
		return cacheErrorRoundTripper{err: err}
	}
	if client == nil || client.Transport == nil {
		return cacheErrorRoundTripper{err: fmt.Errorf("media HTTP transport unavailable")}
	}
	return client.Transport
}

func normalizeS3Endpoint(endpoint string, fallbackSecure bool) (string, bool, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "", fallbackSecure, fmt.Errorf("S3/R2 endpoint is required")
	}
	parsed, err := url.Parse(endpoint)
	if err == nil && parsed.Scheme != "" {
		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			return "", fallbackSecure, fmt.Errorf("unsupported S3/R2 endpoint scheme %q", parsed.Scheme)
		}
		if parsed.Host == "" {
			return "", fallbackSecure, fmt.Errorf("S3/R2 endpoint host is required")
		}
		if strings.Trim(parsed.Path, "/") != "" {
			return "", fallbackSecure, fmt.Errorf("S3/R2 endpoint must not include a path")
		}
		return parsed.Host, parsed.Scheme == "https", nil
	}
	if strings.Contains(endpoint, "/") {
		return "", fallbackSecure, fmt.Errorf("S3/R2 endpoint must be host[:port] or http(s)://host[:port]")
	}
	return endpoint, fallbackSecure, nil
}

func bucketLookup(forcePathStyle bool) minio.BucketLookupType {
	if forcePathStyle {
		return minio.BucketLookupPath
	}
	return minio.BucketLookupAuto
}

var allowedMediaExtensions = map[string]struct{}{
	".mp3":  {},
	".m4a":  {},
	".wav":  {},
	".flac": {},
	".ogg":  {},
	".opus": {},
	".aac":  {},
	".webm": {},
	".mp4":  {},
	".mov":  {},
	".avi":  {},
	".jpg":  {},
	".jpeg": {},
	".png":  {},
	".webp": {},
	".gif":  {},
	".bin":  {},
}

func isAllowedMediaExtension(ext string) bool {
	_, ok := allowedMediaExtensions[strings.ToLower(strings.TrimSpace(ext))]
	return ok
}

func extensionFromURL(rawURL, contentType string) string {
	if parsed, err := url.Parse(rawURL); err == nil {
		ext := strings.ToLower(path.Ext(parsed.Path))
		if isAllowedMediaExtension(ext) {
			return ext
		}
	}
	if mediaType, _, err := mime.ParseMediaType(contentType); err == nil {
		switch mediaType {
		case "audio/mpeg":
			return ".mp3"
		case "audio/mp4", "audio/x-m4a":
			return ".m4a"
		case "audio/wav", "audio/wave", "audio/x-wav":
			return ".wav"
		case "audio/flac":
			return ".flac"
		case "audio/ogg":
			return ".ogg"
		case "audio/opus":
			return ".opus"
		case "audio/aac":
			return ".aac"
		case "audio/webm":
			return ".webm"
		case "video/mp4":
			return ".mp4"
		case "video/webm":
			return ".webm"
		case "video/quicktime":
			return ".mov"
		case "video/x-msvideo", "video/avi", "video/msvideo":
			return ".avi"
		case "image/jpeg":
			return ".jpg"
		case "image/png":
			return ".png"
		case "image/webp":
			return ".webp"
		case "image/gif":
			return ".gif"
		}
		if exts, err := mime.ExtensionsByType(mediaType); err == nil {
			for _, candidate := range exts {
				if isAllowedMediaExtension(candidate) {
					return strings.ToLower(candidate)
				}
			}
		}
	}
	return ".bin"
}

func pathEscapeSegments(value string) string {
	parts := strings.Split(value, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

func newHTTPClient(cfg config.Config, parsedProxy *url.URL) *http.Client {
	return newMediaHTTPClientWithPolicy(cfg, parsedProxy, func() bool { return false })
}

func (c *Cache) newCacheHTTPClient(parsedProxy *url.URL) *http.Client {
	return newMediaHTTPClientWithPolicy(c.cfg, parsedProxy, c.allowLoopback.Load)
}

func newMediaHTTPClientWithPolicy(cfg config.Config, parsedProxy *url.URL, allowLoopbackFn func() bool) *http.Client {
	dialContext := (&net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext
	if parsedProxy == nil {
		dialContext = makeSafeDialContext(allowLoopbackFn)
	}
	transport := &http.Transport{
		DialContext:           dialContext,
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
	if parsedProxy != nil {
		transport.Proxy = http.ProxyURL(parsedProxy)
	} else if !cfg.StrictProxy {
		transport.Proxy = http.ProxyFromEnvironment
	}
	return &http.Client{
		// No whole-body Timeout so slow large media downloads (up to 1 GiB) are
		// governed by ResponseHeaderTimeout + bounded idle read timeout instead.
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return checkMediaRedirect(req, via, allowLoopbackFn())
		},
	}
}

func (c *Cache) safeDialContext() func(ctx context.Context, network, addr string) (net.Conn, error) {
	return makeSafeDialContext(c.allowLoopback.Load)
}

func makeSafeDialContext(allowLoopbackFn func() bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	baseDialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid media dial address %q: %w", addr, err)
		}
		allowLoopback := allowLoopbackFn != nil && allowLoopbackFn()
		if parsedIP, parseErr := netip.ParseAddr(strings.TrimSpace(host)); parseErr == nil {
			if isBlockedSSRFAddr(parsedIP, allowLoopback) {
				return nil, fmt.Errorf("media connection to blocked IP %q refused", parsedIP.Unmap().String())
			}
			return baseDialer.DialContext(ctx, network, net.JoinHostPort(parsedIP.Unmap().String(), port))
		}
		if isBlockedSSRFHost(host, allowLoopback) {
			return nil, fmt.Errorf("media connection to blocked host %q refused", host)
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("resolve media host %q: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("media host %q resolved to no addresses", host)
		}
		pinned := make([]netip.Addr, 0, len(ips))
		for _, ipAddr := range ips {
			parsed, ok := netip.AddrFromSlice(ipAddr.IP)
			if !ok {
				return nil, fmt.Errorf("media host %q resolved to invalid IP %v", host, ipAddr.IP)
			}
			parsed = parsed.Unmap()
			if isBlockedSSRFAddr(parsed, allowLoopback) {
				return nil, fmt.Errorf("media host %q resolved to blocked IP %s", host, parsed.String())
			}
			pinned = append(pinned, parsed)
		}
		var lastErr error
		for _, ip := range pinned {
			conn, dialErr := baseDialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		return nil, lastErr
	}
}

func (c *Cache) mediaCheckRedirect(req *http.Request, via []*http.Request) error {
	return checkMediaRedirect(req, via, c.allowLoopback.Load())
}

func mediaCheckRedirect(req *http.Request, via []*http.Request) error {
	return checkMediaRedirect(req, via, false)
}

func checkMediaRedirect(req *http.Request, via []*http.Request, allowLoopback bool) error {
	if len(via) >= 5 {
		return fmt.Errorf("media download stopped after 5 redirects")
	}
	if _, err := validateMediaURL(req.URL.String(), allowLoopback); err != nil {
		return fmt.Errorf("media redirect blocked: %w", err)
	}
	return nil
}

func validateMediaURL(rawURL string, allowLoopback bool) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("invalid media URL: %w", err)
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("unsupported media URL scheme %q", parsed.Scheme)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("media URL must not include userinfo")
	}
	host := parsed.Hostname()
	if isBlockedSSRFHost(host, allowLoopback) {
		return nil, fmt.Errorf("media host %q is blocked by SSRF policy", host)
	}
	return parsed, nil
}

func isBlockedSSRFAddr(addr netip.Addr, allowLoopback bool) bool {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return true
	}
	if addr.IsLoopback() {
		return !allowLoopback
	}
	return addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsInterfaceLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() ||
		cgnatPrefix.Contains(addr)
}

func isBlockedSSRFHost(host string, allowLoopback bool) bool {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "" {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return isBlockedSSRFAddr(addr, allowLoopback)
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return !allowLoopback
	}
	if strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return true
	}
	return false
}

func isPrivateOrLoopbackHost(host string) bool {
	return isBlockedSSRFHost(host, false)
}

func CleanupLoop(ctx context.Context, dir string, maxAge time.Duration) {
	if maxAge <= 0 || strings.TrimSpace(dir) == "" {
		return
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
				if err != nil || d == nil || d.IsDir() {
					return nil
				}
				info, err := d.Info()
				if err == nil && time.Since(info.ModTime()) > maxAge {
					_ = os.Remove(p)
				}
				return nil
			})
		}
	}
}

func CleanupLoopWithStore(ctx context.Context, db *store.Store, dir string, fallbackMaxAge time.Duration) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			maxAge := fallbackMaxAge
			if db != nil {
				if cfg, err := db.GetCacheConfig(ctx); err == nil && cfg != nil && cfg.Enabled && cfg.Timeout > 0 {
					maxAge = time.Duration(cfg.Timeout) * time.Second
				}
			}
			cleanupDir(dir, maxAge)
		}
	}
}

func cleanupDir(dir string, maxAge time.Duration) {
	if maxAge <= 0 || strings.TrimSpace(dir) == "" {
		return
	}
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d == nil || d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err == nil && time.Since(info.ModTime()) > maxAge {
			_ = os.Remove(p)
		}
		return nil
	})
}
