package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

func (s *Server) adminSecretKey() []byte {
	if len(s.adminJWTSecretBytes) > 0 {
		return s.adminJWTSecretBytes
	}
	return []byte(s.cfg.AdminJWTSecret)
}

func tokenDigest(token string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return hex.EncodeToString(sum[:])
}

func (s *Server) signAdminToken(username string, expires time.Time) string {
	iat := time.Now().UnixNano()
	if epoch := s.adminAuthEpoch.Load(); epoch > iat {
		iat = epoch
	}
	payload := strings.TrimSpace(username) + ":" + strconv.FormatInt(expires.Unix(), 10) + ":" + strconv.FormatInt(iat, 10)
	mac := hmac.New(sha256.New, s.adminSecretKey())
	_, _ = mac.Write([]byte(payload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return base64.RawURLEncoding.EncodeToString([]byte(payload + ":" + sig))
}

func (s *Server) verifyAdminToken(token string) bool {
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return false
	}
	if s.isAdminTokenRevoked(trimmed) {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return false
	}
	parts := strings.Split(string(raw), ":")
	var payload, sig string
	var exp, iat int64
	switch len(parts) {
	case 3:
		exp, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return false
		}
		payload = parts[0] + ":" + parts[1]
		sig = parts[2]
	case 4:
		exp, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return false
		}
		iat, err = strconv.ParseInt(parts[2], 10, 64)
		if err != nil {
			return false
		}
		payload = parts[0] + ":" + parts[1] + ":" + parts[2]
		sig = parts[3]
	default:
		return false
	}
	if time.Now().Unix() > exp {
		return false
	}
	if epoch := s.adminAuthEpoch.Load(); epoch > 0 && iat < epoch {
		return false
	}
	mac := hmac.New(sha256.New, s.adminSecretKey())
	_, _ = mac.Write([]byte(payload))
	expected := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(sig))
}

func (s *Server) revokeAdminToken(token string) {
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return
	}
	now := time.Now().Unix()
	exp := now + int64((24*time.Hour)/time.Second)
	if raw, err := base64.RawURLEncoding.DecodeString(trimmed); err == nil {
		parts := strings.Split(string(raw), ":")
		if len(parts) >= 3 {
			if parsedExp, err := strconv.ParseInt(parts[1], 10, 64); err == nil && parsedExp > now {
				exp = parsedExp
			}
		}
	}
	digest := tokenDigest(trimmed)
	s.revokedTokensMu.Lock()
	if s.revokedTokens == nil {
		s.revokedTokens = make(map[string]int64)
	}
	for k, v := range s.revokedTokens {
		if v < now {
			delete(s.revokedTokens, k)
		}
	}
	s.revokedTokens[digest] = exp
	s.revokedTokensMu.Unlock()
}

func (s *Server) isAdminTokenRevoked(token string) bool {
	digest := tokenDigest(token)
	s.revokedTokensMu.RLock()
	exp, ok := s.revokedTokens[digest]
	s.revokedTokensMu.RUnlock()
	return ok && exp >= time.Now().Unix()
}

func (s *Server) invalidateAllAdminTokens() {
	now := time.Now().UnixNano()
	for {
		prev := s.adminAuthEpoch.Load()
		next := now
		if next <= prev {
			next = prev + 1
		}
		if s.adminAuthEpoch.CompareAndSwap(prev, next) {
			return
		}
	}
}

func hashPassword(password string) (string, error) {
	value, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	return string(value), err
}

func comparePassword(hash, password string) error {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password))
}
