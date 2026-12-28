package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"flowmusic2api/internal/domain"
)

var sensitiveLogKeys = map[string]struct{}{
	"refresh_token":          {},
	"access_token":           {},
	"provider_token":         {},
	"provider_refresh_token": {},
	"flow_bearer":            {},
	"cookies":                {},
	"google_cookies":         {},
	"login_password":         {},
	"password":               {},
	"authorization":          {},
	"cookie":                 {},
	"set-cookie":             {},
	"st":                     {},
	"at":                     {},
	"api_key":                {},
}

var (
	reSensitiveJSONField = regexp.MustCompile(`(?i)("(?:refresh_token|access_token|provider_token|provider_refresh_token|flow_bearer|cookies|google_cookies|login_password|password|authorization|cookie|set-cookie|st|at|api_key)"\s*:\s*)"(?:\\.|[^"\\])*"`)
	reSensitiveHeader    = regexp.MustCompile(`(?im)^(\s*(?:authorization|cookie|set-cookie)\s*:\s*)(.+)$`)
	reSensitiveBearer    = regexp.MustCompile(`(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
)

func redactSensitiveLogText(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return raw
	}
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		var parsed any
		if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
			redacted, changed := redactSensitiveJSONNode(parsed)
			if !changed {
				return raw
			}
			if encoded, err := json.Marshal(redacted); err == nil {
				return string(encoded)
			}
		}
	}
	out := reSensitiveJSONField.ReplaceAllString(raw, `${1}"[REDACTED]"`)
	out = reSensitiveHeader.ReplaceAllString(out, `${1}[REDACTED]`)
	out = reSensitiveBearer.ReplaceAllString(out, `${1}[REDACTED]`)
	return out
}

func redactSensitiveJSONNode(node any) (any, bool) {
	switch typed := node.(type) {
	case map[string]any:
		changed := false
		for k, v := range typed {
			if _, sensitive := sensitiveLogKeys[strings.ToLower(strings.TrimSpace(k))]; sensitive {
				if str, ok := v.(string); ok {
					if str != "" && str != "[REDACTED]" {
						typed[k] = "[REDACTED]"
						changed = true
					}
				} else if v != nil {
					typed[k] = "[REDACTED]"
					changed = true
				}
				continue
			}
			next, childChanged := redactSensitiveJSONNode(v)
			if childChanged {
				typed[k] = next
				changed = true
			}
		}
		return typed, changed
	case []any:
		changed := false
		for i, item := range typed {
			next, childChanged := redactSensitiveJSONNode(item)
			if childChanged {
				typed[i] = next
				changed = true
			}
		}
		return typed, changed
	default:
		return node, false
	}
}

func (s *Store) CreateRequestLog(ctx context.Context, entry domain.RequestLog) (int64, error) {
	reqBody := redactSensitiveLogText(entry.RequestBody)
	respBody := redactSensitiveLogText(entry.ResponseBody)
	respExcerpt := redactSensitiveLogText(entry.ResponseExcerpt)
	query := s.bind(`INSERT INTO request_logs (account_id, operation, request_body, response_body, response_body_excerpt, status_code, duration_ms, status_text, progress, error_summary, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ` + returningID())
	row := s.db.QueryRowContext(ctx, query, entry.AccountID, entry.Operation, reqBody, respBody, respExcerpt, entry.StatusCode, entry.DurationMS, entry.StatusText, entry.Progress, entry.ErrorSummary)
	var id int64
	if err := row.Scan(&id); err != nil {
		return 0, err
	}
	return id, nil
}

func (s *Store) UpdateRequestLog(ctx context.Context, id int64, entry domain.RequestLog) error {
	reqBody := redactSensitiveLogText(entry.RequestBody)
	respBody := redactSensitiveLogText(entry.ResponseBody)
	respExcerpt := redactSensitiveLogText(entry.ResponseExcerpt)
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE request_logs SET account_id = ?, request_body = ?, response_body = ?, response_body_excerpt = ?, status_code = ?, duration_ms = ?, status_text = ?, progress = ?, error_summary = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`), entry.AccountID, reqBody, respBody, respExcerpt, entry.StatusCode, entry.DurationMS, entry.StatusText, entry.Progress, entry.ErrorSummary, id)
	return err
}

// UpdateRequestLogProgress updates only status_text and progress for an in-flight
// request (status_code = 102), avoiding full-row rewrites and preventing races
// with terminal updates.
func (s *Store) UpdateRequestLogProgress(ctx context.Context, id int64, statusText string, progress int) error {
	if id <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE request_logs SET status_text = ?, progress = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ? AND status_code = ?`), statusText, progress, id, 102)
	return err
}

func (s *Store) GetLogs(ctx context.Context, limit int) ([]domain.RequestLog, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.reader().QueryContext(ctx, s.bind(`SELECT l.id, l.account_id, COALESCE(a.email, ''), l.operation, '' AS request_body, '' AS response_body, l.response_body_excerpt, l.status_code, l.duration_ms, l.status_text, l.progress, l.error_summary, l.created_at, l.updated_at FROM request_logs l LEFT JOIN accounts a ON a.id = l.account_id ORDER BY l.id DESC LIMIT ?`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLogs(rows)
}

func (s *Store) GetActiveLogs(ctx context.Context, limit int) ([]domain.RequestLog, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.reader().QueryContext(ctx, s.bind(`SELECT l.id, l.account_id, COALESCE(a.email, ''), l.operation, '' AS request_body, '' AS response_body, l.response_body_excerpt, l.status_code, l.duration_ms, l.status_text, l.progress, l.error_summary, l.created_at, l.updated_at FROM request_logs l LEFT JOIN accounts a ON a.id = l.account_id WHERE l.status_code = ? OR LOWER(l.status_text) IN ('started', 'queued', 'token_selected', 'token_ready', 'streaming', 'polling', 'caching', 'processing', 'running') ORDER BY l.updated_at DESC, l.id DESC LIMIT ?`), 102, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLogs(rows)
}

func (s *Store) FinalizeStaleActiveLogs(ctx context.Context, cutoff time.Time) error {
	if cutoff.IsZero() {
		return nil
	}
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE request_logs SET status_code = ?, status_text = ?, progress = ?, error_summary = CASE WHEN error_summary = '' THEN ? ELSE error_summary END, updated_at = CURRENT_TIMESTAMP WHERE (status_code = ? OR LOWER(status_text) IN ('started', 'queued', 'token_selected', 'token_ready', 'streaming', 'polling', 'caching', 'processing', 'running', 'generating')) AND updated_at < ?`),
		504,
		"timeout",
		100,
		"request did not finish before timeout; marked stale automatically",
		102,
		cutoff.UTC(),
	)
	return err
}

func (s *Store) GetLogDetail(ctx context.Context, id int64) (*domain.RequestLog, error) {
	row := s.reader().QueryRowContext(ctx, s.bind(`SELECT l.id, l.account_id, COALESCE(a.email, ''), l.operation, l.request_body, l.response_body, l.response_body_excerpt, l.status_code, l.duration_ms, l.status_text, l.progress, l.error_summary, l.created_at, l.updated_at FROM request_logs l LEFT JOIN accounts a ON a.id = l.account_id WHERE l.id = ?`), id)
	log, err := scanLog(row)
	if err != nil {
		return nil, translateErr(err)
	}
	log.RequestBody = redactSensitiveLogText(log.RequestBody)
	log.ResponseBody = redactSensitiveLogText(log.ResponseBody)
	log.ResponseExcerpt = redactSensitiveLogText(log.ResponseExcerpt)
	return log, nil
}

func (s *Store) DeleteOldLogs(ctx context.Context, before time.Time) error {
	if before.IsZero() {
		return nil
	}
	_, err := s.db.ExecContext(ctx, s.bind(`DELETE FROM request_logs WHERE created_at < ?`), before.UTC())
	return err
}

func (s *Store) ClearLogs(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM request_logs`)
	return err
}

func scanLog(row scanner) (*domain.RequestLog, error) {
	var log domain.RequestLog
	var accountID sql.NullInt64
	var created, updated nullableTime
	if err := row.Scan(&log.ID, &accountID, &log.AccountEmail, &log.Operation, &log.RequestBody, &log.ResponseBody, &log.ResponseExcerpt, &log.StatusCode, &log.DurationMS, &log.StatusText, &log.Progress, &log.ErrorSummary, &created, &updated); err != nil {
		return nil, err
	}
	if accountID.Valid {
		log.AccountID = &accountID.Int64
	}
	log.CreatedAt = created.Ptr()
	log.UpdatedAt = updated.Ptr()
	log.Duration = float64(log.DurationMS) / 1000
	return &log, nil
}

func scanLogs(rows *sql.Rows) ([]domain.RequestLog, error) {
	out := make([]domain.RequestLog, 0)
	for rows.Next() {
		log, err := scanLog(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *log)
	}
	return out, rows.Err()
}
