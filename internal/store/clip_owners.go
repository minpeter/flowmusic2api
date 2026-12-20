package store

import (
	"context"
	"strings"
)

const maxClipOwnerCacheEntries = 8192

// RecordClipOwner records (or updates) the owning account for a FlowMusic clip or upload.
func (s *Store) RecordClipOwner(ctx context.Context, clipID string, accountID int64) error {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" || accountID <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, s.bind(`INSERT INTO clip_owners (clip_id, account_id, created_at)
VALUES (?, ?, CURRENT_TIMESTAMP)
ON CONFLICT(clip_id) DO UPDATE SET account_id = excluded.account_id, created_at = CURRENT_TIMESTAMP`), clipID, accountID)
	if err == nil {
		s.cacheClipOwner(clipID, accountID)
	}
	return err
}

func (s *Store) cacheClipOwner(clipID string, accountID int64) {
	if clipID == "" || accountID <= 0 {
		return
	}
	if _, existed := s.clipOwnerCache.Load(clipID); existed {
		s.clipOwnerCache.Store(clipID, accountID)
		return
	}
	if s.clipOwnerCacheSize.Load() < maxClipOwnerCacheEntries {
		if _, loaded := s.clipOwnerCache.LoadOrStore(clipID, accountID); !loaded {
			s.clipOwnerCacheSize.Add(1)
		} else {
			s.clipOwnerCache.Store(clipID, accountID)
		}
	}
}

// RecordClipOwners records ownership for a slice of clip IDs.
func (s *Store) RecordClipOwners(ctx context.Context, clipIDs []string, accountID int64) error {
	if accountID <= 0 || len(clipIDs) == 0 {
		return nil
	}
	for _, clipID := range clipIDs {
		if err := s.RecordClipOwner(ctx, clipID, accountID); err != nil {
			return err
		}
	}
	return nil
}

// GetClipOwner looks up the owning account ID for a clip.
func (s *Store) GetClipOwner(ctx context.Context, clipID string) (int64, bool, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return 0, false, nil
	}
	if cached, ok := s.clipOwnerCache.Load(clipID); ok {
		id := cached.(int64)
		return id, id > 0, nil
	}
	var accountID int64
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT account_id FROM clip_owners WHERE clip_id = ?`), clipID).Scan(&accountID)
	if err != nil {
		if translateErr(err) == ErrNotFound {
			return 0, false, nil
		}
		return 0, false, err
	}
	if accountID > 0 {
		s.cacheClipOwner(clipID, accountID)
	}
	return accountID, accountID > 0, nil
}
