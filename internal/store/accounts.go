package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"flowmusic2api/internal/domain"
)

const accountColumns = `a.id, a.email, a.name, a.remark, a.is_active, a.protocol_mode,
a.refresh_token, a.access_token, a.provider_token, a.provider_refresh_token, a.flow_bearer,
a.cookies, a.login_account, a.login_password, a.proxy_url, a.auto_refresh_enabled,
a.refresh_interval_minutes, a.expires_at, a.at_expires, a.last_refresh_at, a.last_refresh_result,
a.last_used_at, a.credits, a.credits_updated_at, a.tokens_remaining, a.subscription_tier, a.use_count,
a.music_count, a.today_music_count, a.image_count, a.video_count, a.error_count,
a.today_error_count, a.consecutive_error_count, a.created_at, a.updated_at,
a.image_enabled, a.video_enabled, a.upscale_enabled, a.image_concurrency, a.video_concurrency, a.revision`

var allowedAccountUpdateFields = map[string]struct{}{
	"email": {}, "name": {}, "remark": {}, "is_active": {}, "protocol_mode": {},
	"refresh_token": {}, "access_token": {}, "provider_token": {}, "provider_refresh_token": {},
	"flow_bearer": {}, "cookies": {}, "login_account": {}, "login_password": {}, "proxy_url": {},
	"auto_refresh_enabled": {}, "refresh_interval_minutes": {}, "expires_at": {}, "at_expires": {},
	"last_refresh_at": {}, "last_refresh_result": {}, "last_used_at": {}, "credits": {},
	"credits_updated_at": {},
	"tokens_remaining": {}, "subscription_tier": {}, "use_count": {}, "music_count": {},
	"today_music_count": {}, "image_count": {}, "video_count": {}, "error_count": {},
	"today_error_count": {}, "consecutive_error_count": {}, "today_date": {},
}

func (s *Store) ListAccounts(ctx context.Context) ([]domain.Account, error) {
	rows, err := s.reader().QueryContext(ctx, `SELECT `+accountColumns+` FROM accounts a ORDER BY a.id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAccounts(rows)
}

// GetActiveAccounts returns a fresh copy of active accounts using a lock-free
// atomic snapshot cache invalidated on every account mutation.
func (s *Store) GetActiveAccounts(ctx context.Context) ([]domain.Account, error) {
	snap, err := s.GetActiveAccountsSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]domain.Account, len(snap))
	copy(out, snap)
	return out, nil
}

// GetActiveAccountsSnapshot returns a read-only cached slice of active accounts
// without copying; callers MUST NOT mutate the returned slice elements in place.
func (s *Store) GetActiveAccountsSnapshot(ctx context.Context) ([]domain.Account, error) {
	if cached := s.activeAccCache.Load(); cached != nil && cacheValid(cached.expiresAt) {
		return cached.val, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, err, _ := s.sf.Do("active_accounts", func() (any, error) {
		if cached := s.activeAccCache.Load(); cached != nil && cacheValid(cached.expiresAt) {
			return cached.val, nil
		}
		qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		rows, err := s.reader().QueryContext(qctx, s.bind(`SELECT `+accountColumns+` FROM accounts a WHERE a.is_active = ? ORDER BY a.last_used_at ASC, a.id ASC`), true)
		if err != nil {
			return ([]domain.Account)(nil), err
		}
		defer rows.Close()
		accounts, err := scanAccounts(rows)
		if err != nil {
			return ([]domain.Account)(nil), err
		}
		s.activeAccCache.Store(&cachedItem[[]domain.Account]{val: accounts, expiresAt: s.cacheExpiry()})
		return accounts, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]domain.Account), nil
}

func (s *Store) GetAccount(ctx context.Context, id int64) (*domain.Account, error) {
	row := s.reader().QueryRowContext(ctx, s.bind(`SELECT `+accountColumns+` FROM accounts a WHERE a.id = ?`), id)
	account, err := scanAccount(row)
	if err != nil {
		return nil, translateErr(err)
	}
	return account, nil
}

func (s *Store) GetAccountByEmail(ctx context.Context, email string) (*domain.Account, error) {
	email = strings.TrimSpace(email)
	if email == "" {
		return nil, ErrNotFound
	}
	row := s.reader().QueryRowContext(ctx, s.bind(`SELECT `+accountColumns+` FROM accounts a WHERE a.email = ?`), email)
	account, err := scanAccount(row)
	if err != nil {
		return nil, translateErr(err)
	}
	return account, nil
}

func (s *Store) GetAccountByRefreshToken(ctx context.Context, refreshToken string) (*domain.Account, error) {
	refreshToken = strings.TrimSpace(refreshToken)
	if refreshToken == "" {
		return nil, ErrNotFound
	}
	row := s.reader().QueryRowContext(ctx, s.bind(`SELECT `+accountColumns+` FROM accounts a WHERE a.refresh_token = ? LIMIT 1`), refreshToken)
	account, err := scanAccount(row)
	if err != nil {
		return nil, translateErr(err)
	}
	return account, nil
}

func (s *Store) CreateAccount(ctx context.Context, a domain.Account) (int64, error) {
	email := strings.TrimSpace(firstNonEmpty(a.Email, a.LoginAccount))
	if email == "" {
		email = fmt.Sprintf("account-%d@local", time.Now().UnixNano())
	}
	if a.ProtocolMode == "" {
		if firstNonEmpty(a.FlowBearer, a.AT, a.AccessToken) != "" && firstNonEmpty(a.RefreshToken, a.ST) == "" {
			a.ProtocolMode = "bearer"
		} else {
			a.ProtocolMode = "refresh_token"
		}
	}
	a.ProtocolMode = domain.NormalizeProtocolMode(a.ProtocolMode)
	if a.RefreshIntervalMins <= 0 {
		a.RefreshIntervalMins = 30
	}
	if !a.CapabilityFlagsSet && !a.ImageEnabled && !a.VideoEnabled && !a.UpscaleEnabled {
		a.ImageEnabled = true
		a.VideoEnabled = true
		a.UpscaleEnabled = true
	}
	query := s.bind(`INSERT INTO accounts (
email, name, remark, is_active, protocol_mode, refresh_token, access_token, provider_token,
provider_refresh_token, flow_bearer, cookies, login_account, login_password, proxy_url,
auto_refresh_enabled, refresh_interval_minutes, expires_at, at_expires, credits,
tokens_remaining, subscription_tier, image_enabled, video_enabled, upscale_enabled,
image_concurrency, video_concurrency, today_date, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) ` + returningID())
	row := s.db.QueryRowContext(ctx, query,
		email, a.Name, a.Remark, true, a.ProtocolMode, firstNonEmpty(a.RefreshToken, a.ST),
		a.AccessToken, a.ProviderToken, a.ProviderRefreshToken, firstNonEmpty(a.FlowBearer, a.AT),
		a.Cookies, a.LoginAccount, a.LoginPassword, firstNonEmpty(a.ProxyURL, s.cfg.DefaultProxyURL),
		a.AutoRefreshEnabled, a.RefreshIntervalMins, nullableArg(a.ExpiresAt), nullableArg(a.ATExpires),
		a.Credits, a.TokensRemaining, a.SubscriptionTier, a.ImageEnabled, a.VideoEnabled, a.UpscaleEnabled,
		defaultInt(a.ImageConcurrency, -1), defaultInt(a.VideoConcurrency, -1), today())
	var id int64
	if err := row.Scan(&id); err != nil {
		return 0, err
	}
	s.activeAccCache.Store(nil)
	return id, nil
}

func (s *Store) UpsertAccount(ctx context.Context, a domain.Account) (int64, bool, error) {
	email := strings.TrimSpace(firstNonEmpty(a.Email, a.LoginAccount))
	if email != "" {
		existing, err := s.GetAccountByEmail(ctx, email)
		if err != nil && err != ErrNotFound {
			return 0, false, err
		}
		if existing != nil {
			a.Email = email
			if err := s.UpdateAccount(ctx, existing.ID, a); err != nil {
				return 0, false, err
			}
			return existing.ID, true, nil
		}
	}
	id, err := s.CreateAccount(ctx, a)
	return id, false, err
}

func (s *Store) UpdateAccount(ctx context.Context, id int64, a domain.Account) error {
	existing, err := s.GetAccount(ctx, id)
	if err != nil {
		return err
	}
	if a.Revision > 0 && existing.Revision != a.Revision {
		return ErrAccountRevisionConflict
	}
	email := updateStringValue(firstNonEmpty(a.Email), existing.Email, explicitAccountField(a, "email"))
	name := updateStringValue(a.Name, existing.Name, explicitAccountField(a, "name"))
	remark := updateStringValue(a.Remark, existing.Remark, explicitAccountField(a, "remark"))
	loginAccount := updateStringValue(a.LoginAccount, existing.LoginAccount, explicitAccountField(a, "login_account"))
	proxyURL := updateStringValue(a.ProxyURL, existing.ProxyURL, explicitAccountField(a, "proxy_url"))
	if a.ProtocolMode == "" && !explicitAccountField(a, "protocol_mode") {
		a.ProtocolMode = existing.ProtocolMode
	}
	a.ProtocolMode = domain.NormalizeProtocolMode(a.ProtocolMode)
	if a.RefreshIntervalMins <= 0 {
		a.RefreshIntervalMins = existing.RefreshIntervalMins
	}
	if a.RefreshIntervalMins <= 0 {
		a.RefreshIntervalMins = 30
	}
	if !a.CapabilityFlagsSet && !a.ImageEnabled && !a.VideoEnabled && !a.UpscaleEnabled {
		a.ImageEnabled = existing.ImageEnabled
		a.VideoEnabled = existing.VideoEnabled
		a.UpscaleEnabled = existing.UpscaleEnabled
	}
	if a.ImageConcurrency == 0 {
		a.ImageConcurrency = existing.ImageConcurrency
	}
	if a.VideoConcurrency == 0 {
		a.VideoConcurrency = existing.VideoConcurrency
	}

	// Build dynamic SET clauses so credential columns that were NOT explicitly
	// changed by the caller are left untouched in SQL and cannot clobber
	// concurrent background token rotations.
	setParts := []string{
		"email = ?",
		"name = ?",
		"remark = ?",
		"protocol_mode = ?",
		"login_account = ?",
		"proxy_url = ?",
		"auto_refresh_enabled = ?",
		"refresh_interval_minutes = ?",
		"image_enabled = ?",
		"video_enabled = ?",
		"upscale_enabled = ?",
		"image_concurrency = ?",
		"video_concurrency = ?",
	}
	args := []any{
		email,
		name,
		remark,
		a.ProtocolMode,
		loginAccount,
		proxyURL,
		a.AutoRefreshEnabled,
		a.RefreshIntervalMins,
		a.ImageEnabled,
		a.VideoEnabled,
		a.UpscaleEnabled,
		defaultInt(a.ImageConcurrency, -1),
		defaultInt(a.VideoConcurrency, -1),
	}

	if nextRT := strings.TrimSpace(firstNonEmpty(a.RefreshToken, a.ST)); (explicitAccountField(a, "refresh_token") || nextRT != "") && nextRT != existing.RefreshToken {
		setParts = append(setParts, "refresh_token = ?")
		args = append(args, nextRT)
	}
	if nextFB := strings.TrimSpace(firstNonEmpty(a.FlowBearer, a.AT, a.AccessToken)); (explicitAccountField(a, "flow_bearer") || nextFB != "") && nextFB != existing.FlowBearer {
		nextAT := strings.TrimSpace(firstNonEmpty(a.AccessToken, a.FlowBearer, a.AT))
		setParts = append(setParts, "flow_bearer = ?", "access_token = ?")
		args = append(args, nextFB, nextAT)
	}
	if nextPT := strings.TrimSpace(a.ProviderToken); (explicitAccountField(a, "provider_token") || nextPT != "") && nextPT != existing.ProviderToken {
		setParts = append(setParts, "provider_token = ?")
		args = append(args, nextPT)
	}
	if nextPRT := strings.TrimSpace(a.ProviderRefreshToken); (explicitAccountField(a, "provider_refresh_token") || nextPRT != "") && nextPRT != existing.ProviderRefreshToken {
		setParts = append(setParts, "provider_refresh_token = ?")
		args = append(args, nextPRT)
	}
	if nextCookies := strings.TrimSpace(a.Cookies); (explicitAccountField(a, "cookies") || nextCookies != "") && nextCookies != existing.Cookies {
		setParts = append(setParts, "cookies = ?")
		args = append(args, nextCookies)
	}
	nextLoginPassword := strings.TrimSpace(a.LoginPassword)
	if nextLoginPassword != "" || (explicitAccountField(a, "login_password") && clearAccountField(a, "login_password")) {
		setParts = append(setParts, "login_password = ?")
		args = append(args, nextLoginPassword)
	}
	if a.ExpiresAt != nil {
		setParts = append(setParts, "expires_at = ?")
		args = append(args, nullableArg(a.ExpiresAt))
	}
	if a.ATExpires != nil {
		setParts = append(setParts, "at_expires = ?")
		args = append(args, nullableArg(a.ATExpires))
	}

	setParts = append(setParts, "revision = revision + 1", "updated_at = CURRENT_TIMESTAMP")

	whereClause := "WHERE id = ?"
	args = append(args, id)
	if a.Revision > 0 {
		whereClause = "WHERE id = ? AND revision = ?"
		args = append(args, a.Revision)
	}

	res, err := s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET `+strings.Join(setParts, ", ")+` `+whereClause), args...)
	s.activeAccCache.Store(nil)
	if err != nil {
		return err
	}
	if a.Revision > 0 {
		if affected, affErr := res.RowsAffected(); affErr == nil && affected == 0 {
			if _, getErr := s.GetAccount(ctx, id); getErr != nil {
				return getErr
			}
			return ErrAccountRevisionConflict
		}
	}
	return nil
}

func explicitAccountField(account domain.Account, field string) bool {
	return account.ExplicitFields != nil && account.ExplicitFields[field]
}

func clearAccountField(account domain.Account, field string) bool {
	return account.ClearFields != nil && account.ClearFields[field]
}

func updateStringValue(next, existing string, explicit bool) string {
	next = strings.TrimSpace(next)
	if explicit {
		return next
	}
	return firstNonEmpty(next, existing)
}

func (s *Store) UpdateAccountFields(ctx context.Context, id int64, updates map[string]any) error {
	if len(updates) == 0 {
		return nil
	}
	keys := make([]string, 0, len(updates))
	for key := range updates {
		if _, ok := allowedAccountUpdateFields[key]; ok {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys)+1)
	args := make([]any, 0, len(keys)+1)
	for _, key := range keys {
		parts = append(parts, key+" = ?")
		args = append(args, updates[key])
	}
	parts = append(parts, "revision = revision + 1", "updated_at = CURRENT_TIMESTAMP")
	args = append(args, id)
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET `+strings.Join(parts, ", ")+` WHERE id = ?`), args...)
	s.activeAccCache.Store(nil)
	return err
}

// UpdateAccountFieldsWithRefreshTokenCAS atomically updates account fields only
// if the persisted refresh_token still matches expectedRefreshToken. This prevents
// concurrent workers or processes from overwriting a newer rotated refresh token.
func (s *Store) UpdateAccountFieldsWithRefreshTokenCAS(ctx context.Context, id int64, expectedRefreshToken string, updates map[string]any) error {
	if len(updates) == 0 {
		return nil
	}
	keys := make([]string, 0, len(updates))
	for key := range updates {
		if _, ok := allowedAccountUpdateFields[key]; ok {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys)+1)
	args := make([]any, 0, len(keys)+2)
	for _, key := range keys {
		parts = append(parts, key+" = ?")
		args = append(args, updates[key])
	}
	parts = append(parts, "revision = revision + 1", "updated_at = CURRENT_TIMESTAMP")
	args = append(args, id, expectedRefreshToken)
	res, err := s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET `+strings.Join(parts, ", ")+` WHERE id = ? AND refresh_token = ?`), args...)
	s.activeAccCache.Store(nil)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		if _, getErr := s.GetAccount(ctx, id); getErr != nil {
			return getErr
		}
		return ErrRefreshTokenConflict
	}
	return nil
}

func (s *Store) DeleteAccount(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, s.bind(`DELETE FROM accounts WHERE id = ?`), id)
	s.activeAccCache.Store(nil)
	return err
}

func (s *Store) SetAccountActive(ctx context.Context, id int64, active bool) error {
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET is_active = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?`), active, id)
	s.activeAccCache.Store(nil)
	return err
}

func (s *Store) TouchAccountUsed(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET last_used_at = CURRENT_TIMESTAMP, use_count = use_count + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?`), id)
	s.activeAccCache.Store(nil)
	return err
}

func (s *Store) IncrementAccountStat(ctx context.Context, id int64, stat string, success bool) error {
	return s.updateAccountStat(ctx, id, stat, success, false)
}

// RecordAccountGenerationResult atomically updates daily counters, success/error
// stats, last_used_at, and use_count in a single SQL statement.
func (s *Store) RecordAccountGenerationResult(ctx context.Context, id int64, stat string, success bool) error {
	return s.updateAccountStat(ctx, id, stat, success, true)
}

func (s *Store) updateAccountStat(ctx context.Context, id int64, stat string, success bool, touchUsed bool) error {
	setDate := today()
	touchClause := ""
	if touchUsed {
		touchClause = ", last_used_at = CURRENT_TIMESTAMP, use_count = use_count + 1"
	}
	var err error
	if !success {
		_, err = s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET
today_music_count = CASE WHEN today_date <> ? THEN 0 ELSE today_music_count END,
today_error_count = CASE WHEN today_date <> ? THEN 1 ELSE today_error_count + 1 END,
today_date = ?,
error_count = error_count + 1,
consecutive_error_count = consecutive_error_count + 1`+touchClause+`,
updated_at = CURRENT_TIMESTAMP
WHERE id = ?`), setDate, setDate, setDate, id)
		s.activeAccCache.Store(nil)
		return err
	}
	switch strings.ToLower(strings.TrimSpace(stat)) {
	case "image":
		_, err = s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET
today_music_count = CASE WHEN today_date <> ? THEN 0 ELSE today_music_count END,
today_error_count = CASE WHEN today_date <> ? THEN 0 ELSE today_error_count END,
today_date = ?,
image_count = image_count + 1,
consecutive_error_count = 0`+touchClause+`,
updated_at = CURRENT_TIMESTAMP
WHERE id = ?`), setDate, setDate, setDate, id)
	case "video":
		_, err = s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET
today_music_count = CASE WHEN today_date <> ? THEN 0 ELSE today_music_count END,
today_error_count = CASE WHEN today_date <> ? THEN 0 ELSE today_error_count END,
today_date = ?,
video_count = video_count + 1,
consecutive_error_count = 0`+touchClause+`,
updated_at = CURRENT_TIMESTAMP
WHERE id = ?`), setDate, setDate, setDate, id)
	default:
		_, err = s.db.ExecContext(ctx, s.bind(`UPDATE accounts SET
today_music_count = CASE WHEN today_date <> ? THEN 1 ELSE today_music_count + 1 END,
today_error_count = CASE WHEN today_date <> ? THEN 0 ELSE today_error_count END,
today_date = ?,
music_count = music_count + 1,
consecutive_error_count = 0`+touchClause+`,
updated_at = CURRENT_TIMESTAMP
WHERE id = ?`), setDate, setDate, setDate, id)
	}
	s.activeAccCache.Store(nil)
	return err
}

func (s *Store) GetDashboardStats(ctx context.Context) (domain.DashboardStats, error) {
	var stats domain.DashboardStats
	row := s.reader().QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(CASE WHEN is_active THEN 1 ELSE 0 END), 0), COALESCE(SUM(music_count), 0), COALESCE(SUM(today_music_count), 0), COALESCE(SUM(image_count), 0), COALESCE(SUM(video_count), 0), COALESCE(SUM(error_count), 0), COALESCE(SUM(today_error_count), 0) FROM accounts`)
	if err := row.Scan(&stats.TotalTokens, &stats.ActiveTokens, &stats.TotalMusic, &stats.TodayMusic, &stats.TotalImages, &stats.TotalVideos, &stats.TotalErrors, &stats.TodayErrors); err != nil {
		return stats, err
	}
	stats.TodayImages = 0
	stats.TodayVideos = 0
	return stats, nil
}

type scanner interface{ Scan(dest ...any) error }

func scanAccount(row scanner) (*domain.Account, error) {
	var a domain.Account
	var expires, atExpires, lastRefresh, lastUsed, creditsUpdated, created, updated nullableTime
	if err := row.Scan(&a.ID, &a.Email, &a.Name, &a.Remark, &a.IsActive, &a.ProtocolMode,
		&a.RefreshToken, &a.AccessToken, &a.ProviderToken, &a.ProviderRefreshToken, &a.FlowBearer,
		&a.Cookies, &a.LoginAccount, &a.LoginPassword, &a.ProxyURL, &a.AutoRefreshEnabled,
		&a.RefreshIntervalMins, &expires, &atExpires, &lastRefresh, &a.LastRefreshResult,
		&lastUsed, &a.Credits, &creditsUpdated, &a.TokensRemaining, &a.SubscriptionTier, &a.UseCount,
		&a.MusicCount, &a.TodayMusicCount, &a.ImageCount, &a.VideoCount, &a.ErrorCount,
		&a.TodayErrorCount, &a.ConsecutiveErrorCount, &created, &updated, &a.ImageEnabled,
		&a.VideoEnabled, &a.UpscaleEnabled, &a.ImageConcurrency, &a.VideoConcurrency, &a.Revision); err != nil {
		return nil, err
	}
	a.ExpiresAt = expires.Ptr()
	a.ATExpires = atExpires.Ptr()
	a.LastRefreshAt = lastRefresh.Ptr()
	a.LastUsedAt = lastUsed.Ptr()
	a.CreditsUpdatedAt = creditsUpdated.Ptr()
	a.CreatedAt = created.Ptr()
	a.UpdatedAt = updated.Ptr()
	a.ST = a.RefreshToken
	a.AT = a.FlowBearer
	return &a, nil
}

func scanAccounts(rows *sql.Rows) ([]domain.Account, error) {
	out := make([]domain.Account, 0)
	for rows.Next() {
		account, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *account)
	}
	return out, rows.Err()
}
