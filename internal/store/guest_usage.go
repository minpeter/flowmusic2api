package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrGuestDailyLimitReached       = errors.New("daily guest trial limit reached")
	ErrGuestGlobalDailyLimitReached = errors.New("global daily guest trial limit reached")
)

func guestUsageDate() string {
	return time.Now().UTC().Format("2006-01-02")
}

func (s *Store) GetTodayGuestUsage(ctx context.Context, clientIP string) (int, error) {
	var count int
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT use_count FROM guest_usage WHERE client_ip = ? AND date = ?`), clientIP, guestUsageDate()).Scan(&count)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("get guest usage: %w", translateErr(err))
	}
	return count, nil
}

func (s *Store) GetTodayGlobalGuestUsage(ctx context.Context) (int, error) {
	var count int
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT COALESCE(SUM(use_count), 0) FROM guest_usage WHERE date = ?`), guestUsageDate()).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("get global guest usage: %w", translateErr(err))
	}
	return count, nil
}

func (s *Store) IncrementGuestUsage(ctx context.Context, clientIP string) error {
	_, err := s.db.ExecContext(ctx, s.bind(`INSERT INTO guest_usage (client_ip, date, use_count) VALUES (?, ?, 1) ON CONFLICT(client_ip, date) DO UPDATE SET use_count = guest_usage.use_count + 1, updated_at = CURRENT_TIMESTAMP`), clientIP, guestUsageDate())
	return err
}

// ReserveGuestUsage atomically checks per-client and global daily limits and
// increments guest_usage within a single transaction so concurrent requests
// cannot bypass daily quotas via check-then-act races.
func (s *Store) ReserveGuestUsage(ctx context.Context, day, clientKey string, perClientLimit, globalLimit int) error {
	day = strings.TrimSpace(day)
	if day == "" {
		day = guestUsageDate()
	}
	clientKey = strings.TrimSpace(clientKey)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin guest usage tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if s.dialect == "postgres" {
		lockKey := "guest_usage:" + day
		if globalLimit <= 0 {
			lockKey += ":" + clientKey
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, lockKey); err != nil {
			return fmt.Errorf("lock guest usage: %w", err)
		}
	}

	if perClientLimit > 0 {
		var used int
		err := tx.QueryRowContext(ctx, s.bind(`SELECT use_count FROM guest_usage WHERE client_ip = ? AND date = ?`), clientKey, day).Scan(&used)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check client guest usage: %w", translateErr(err))
		}
		if used >= perClientLimit {
			return ErrGuestDailyLimitReached
		}
	}

	if globalLimit > 0 {
		var globalUsed int
		if err := tx.QueryRowContext(ctx, s.bind(`SELECT COALESCE(SUM(use_count), 0) FROM guest_usage WHERE date = ?`), day).Scan(&globalUsed); err != nil {
			return fmt.Errorf("check global guest usage: %w", translateErr(err))
		}
		if globalUsed >= globalLimit {
			return ErrGuestGlobalDailyLimitReached
		}
	}

	if _, err := tx.ExecContext(ctx, s.bind(`INSERT INTO guest_usage (client_ip, date, use_count) VALUES (?, ?, 1) ON CONFLICT(client_ip, date) DO UPDATE SET use_count = guest_usage.use_count + 1, updated_at = CURRENT_TIMESTAMP`), clientKey, day); err != nil {
		return fmt.Errorf("reserve guest usage: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit guest usage: %w", err)
	}
	return nil
}

// ReleaseGuestUsage decrements a previously reserved guest quota slot (e.g. on
// immediate pre-upstream 400 validation errors).
func (s *Store) ReleaseGuestUsage(ctx context.Context, day, clientKey string) error {
	day = strings.TrimSpace(day)
	if day == "" {
		day = guestUsageDate()
	}
	clientKey = strings.TrimSpace(clientKey)
	_, err := s.db.ExecContext(ctx, s.bind(`UPDATE guest_usage SET use_count = CASE WHEN use_count > 0 THEN use_count - 1 ELSE 0 END, updated_at = CURRENT_TIMESTAMP WHERE client_ip = ? AND date = ?`), clientKey, day)
	return err
}
