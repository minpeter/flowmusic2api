package store

import (
	"context"
	"strings"
)

// RecordClipOwner records (or updates) the owning account for a FlowMusic clip or upload.
func (s *Store) RecordClipOwner(ctx context.Context, clipID string, accountID int64) error {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" || accountID <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, s.bind(`INSERT INTO clip_owners (clip_id, account_id, created_at)
VALUES (?, ?, CURRENT_TIMESTAMP)
ON CONFLICT(clip_id) DO UPDATE SET account_id = excluded.account_id, created_at = CURRENT_TIMESTAMP`), clipID, accountID)
	return err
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
	var accountID int64
	err := s.reader().QueryRowContext(ctx, s.bind(`SELECT account_id FROM clip_owners WHERE clip_id = ?`), clipID).Scan(&accountID)
	if err != nil {
		if translateErr(err) == ErrNotFound {
			return 0, false, nil
		}
		return 0, false, err
	}
	return accountID, accountID > 0, nil
}
