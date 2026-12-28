package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"

	"golang.org/x/sync/singleflight"
)

// RegionEdit defines a [start_s, end_s] time span for Lyria 4 inpainting or extension.
type RegionEdit struct {
	StartS float64 `json:"start_s"`
	EndS   float64 `json:"end_s"`
}

// StudioGenerateRequest captures both direct tool-call and chat/mono generation options.
type StudioGenerateRequest struct {
	Prompt           string       `json:"prompt"`
	Model            string       `json:"model"`
	Mode             string       `json:"mode"`     // "chat" (default) or "direct" (tool-call)
	Protocol         string       `json:"protocol"` // "classic" (default) or "mono"
	ConversationID   string       `json:"conversation_id,omitempty"`
	SongPlanID       string       `json:"song_plan_id,omitempty"`
	Title            string       `json:"title,omitempty"`
	Lyrics           string       `json:"lyrics,omitempty"`
	NegativePrompt   string       `json:"negative_prompt,omitempty"`
	BPM              int          `json:"bpm,omitempty"`
	DurationSeconds  int          `json:"duration_seconds,omitempty"`
	DurationS        *float64     `json:"duration_s,omitempty"`
	Instrumental     bool         `json:"instrumental,omitempty"`
	Seed             *int64       `json:"seed,omitempty"`
	PromptStrength   *float64     `json:"prompt_strength,omitempty"`
	ImageID          string       `json:"image_id,omitempty"`
	ReferenceClipIDs []string     `json:"reference_clip_ids,omitempty"`
	RegionEdits      []RegionEdit `json:"region_edits,omitempty"`
	Instruction      string       `json:"instruction,omitempty"`
	MaxCredits       *int         `json:"max_credits,omitempty"`
	DryRun           bool         `json:"dry_run,omitempty"`
}

func (r StudioGenerateRequest) effectiveDurationSeconds() int {
	if r.DurationSeconds > 0 {
		return r.DurationSeconds
	}
	if r.DurationS != nil && !math.IsNaN(*r.DurationS) && !math.IsInf(*r.DurationS, 0) && *r.DurationS > 0 {
		return int(math.Round(*r.DurationS))
	}
	return 0
}

// StudioSongPlanRequest configures a standalone Lyria 4 lyria__write_song_plan call.
type StudioSongPlanRequest struct {
	Prompt           string       `json:"prompt"`
	Model            string       `json:"model,omitempty"`
	Protocol         string       `json:"protocol,omitempty"`
	ConversationID   string       `json:"conversation_id,omitempty"`
	Title            string       `json:"title,omitempty"`
	Lyrics           string       `json:"lyrics,omitempty"`
	NegativePrompt   string       `json:"negative_prompt,omitempty"`
	BPM              int          `json:"bpm,omitempty"`
	DurationSeconds  int          `json:"duration_seconds,omitempty"`
	DurationS        *float64     `json:"duration_s,omitempty"`
	Instrumental     bool         `json:"instrumental,omitempty"`
	ReferenceClipIDs []string     `json:"reference_clip_ids,omitempty"`
	RegionEdits      []RegionEdit `json:"region_edits,omitempty"`
}

// StudioSongPlanResult captures the structured Lyria 4 song plan returned by lyria__write_song_plan.
type StudioSongPlanResult struct {
	SongPlanID     string         `json:"song_plan_id"`
	ConversationID string         `json:"conversation_id,omitempty"`
	JobID          string         `json:"job_id,omitempty"`
	Title          string         `json:"title,omitempty"`
	Lyrics         string         `json:"lyrics,omitempty"`
	SoundPrompt    string         `json:"sound_prompt,omitempty"`
	Focus          string         `json:"focus,omitempty"`
	Model          string         `json:"model,omitempty"`
	Plan           map[string]any `json:"plan,omitempty"`
}

// StudioEditRequest configures Extend / Inpaint-Replace / Cover / Stem / Translate / Modify / Trim / Tempo edits on existing clip(s).
type StudioEditRequest struct {
	ReferenceClipID  string       `json:"reference_clip_id"`
	ReferenceClipIDs []string     `json:"reference_clip_ids,omitempty"`
	EditMode         string       `json:"edit_mode"` // "extend" | "replace" | "cover" | "stem" | "translate" | "modify" | "trim" | "tempo"
	Prompt           string       `json:"prompt"`
	NegativePrompt   string       `json:"negative_prompt,omitempty"`
	Model            string       `json:"model,omitempty"`
	Protocol         string       `json:"protocol,omitempty"` // "classic" | "mono"
	ConversationID   string       `json:"conversation_id,omitempty"`
	Title            string       `json:"title,omitempty"`
	Lyrics           string       `json:"lyrics,omitempty"`
	BPM              int          `json:"bpm,omitempty"`
	Instrumental     bool         `json:"instrumental,omitempty"`
	RegionEdits      []RegionEdit `json:"region_edits,omitempty"`
	StartS           *float64     `json:"start_s,omitempty"`
	EndS             *float64     `json:"end_s,omitempty"`
	Speed            *float64     `json:"speed,omitempty"`
	Semitones        *float64     `json:"semitones,omitempty"`
	ExtendFromS      *float64     `json:"extend_from_s,omitempty"`
	ExtendS          float64      `json:"extend_s,omitempty"`
	ClipDurationS    float64      `json:"clip_duration_s,omitempty"`
	PromptStrength   *float64     `json:"prompt_strength,omitempty"`
	Seed             *int64       `json:"seed,omitempty"`
	Instruction      string       `json:"instruction,omitempty"`
	MaxCredits       *int         `json:"max_credits,omitempty"`
	DryRun           bool         `json:"dry_run,omitempty"`
}

func (r StudioEditRequest) effectiveReferenceClipIDs() []string {
	ids := make([]string, 0, len(r.ReferenceClipIDs)+1)
	if id := strings.TrimSpace(r.ReferenceClipID); id != "" {
		ids = append(ids, id)
	}
	for _, id := range r.ReferenceClipIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			ids = appendUnique(ids, trimmed)
		}
	}
	return ids
}

// DryRunEstimate describes estimated credit cost before making any paid upstream request.
type DryRunEstimate struct {
	DryRun           bool   `json:"dry_run"`
	Model            string `json:"model"`
	Mode             string `json:"mode"`
	Protocol         string `json:"protocol"`
	EditMode         string `json:"edit_mode,omitempty"`
	EstimatedCredits int    `json:"estimated_credits"`
	MaxCredits       *int   `json:"max_credits,omitempty"`
	WithinBudget     bool   `json:"within_budget"`
}

// EstimateMusicCredits returns a conservative credit estimate for pre-spend budgeting.
func EstimateMusicCredits(model, editMode string) int {
	switch strings.ToLower(strings.TrimSpace(editMode)) {
	case "trim", "tempo", "speed", "convert":
		return 0
	}
	return 5
}

// CheckCreditBudget fails closed before any upstream call if estimated cost exceeds maxCredits.
func CheckCreditBudget(estimated int, maxCredits *int) error {
	if maxCredits == nil {
		return nil
	}
	if *maxCredits < 0 || estimated > *maxCredits {
		return fmt.Errorf("%w: estimated cost (%d credits) exceeds max_credits (%d)", ErrCreditBudgetExceeded, estimated, *maxCredits)
	}
	return nil
}

func validateRegionEdits(regions []RegionEdit) error {
	for i, r := range regions {
		if r.StartS < 0 {
			return fmt.Errorf("%w: region_edits[%d].start_s must be >= 0", ErrInvalidInput, i)
		}
		if r.EndS <= r.StartS {
			return fmt.Errorf("%w: region_edits[%d].end_s (%.2f) must be > start_s (%.2f)", ErrInvalidInput, i, r.EndS, r.StartS)
		}
	}
	return nil
}

func validatePromptStrength(v *float64) error {
	if v == nil {
		return nil
	}
	if *v < 0.01 || *v > 1.0 {
		return fmt.Errorf("%w: prompt_strength must be between 0.01 and 1.0", ErrInvalidInput)
	}
	return nil
}

// StemOutput represents one separated audio stem (vocals, drums, bass, instrumental, etc.).
type StemOutput struct {
	Name        string `json:"name"`
	URL         string `json:"url,omitempty"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	Base64      string `json:"base64,omitempty"`
}

// StudioVideoRequest configures Veo 3.1 Fast video generation.
type StudioVideoRequest struct {
	ImageID string `json:"image_id,omitempty"`
	Prompt  string `json:"prompt"`
	Wait    bool   `json:"wait"`
}

type cachedUpstreamModels struct {
	models    []UpstreamModelInfo
	expiresAt int64
}

// StudioService orchestrates all extended FlowMusic studio capabilities with
// lock-free caching, tier-aware leasing, 429 cooldown handling, and parallel caching.
type StudioService struct {
	cfg        config.Config
	db         *store.Store
	accounts   *AccountService
	client     *FlowMusicClient
	cache      *storage.Cache
	generation *GenerationService

	upstreamModelsCache atomic.Pointer[cachedUpstreamModels]
	upstreamModelsSF    singleflight.Group
}

func NewStudioService(
	cfg config.Config,
	db *store.Store,
	accounts *AccountService,
	client *FlowMusicClient,
	cache *storage.Cache,
	generation *GenerationService,
) *StudioService {
	return &StudioService{
		cfg:        cfg,
		db:         db,
		accounts:   accounts,
		client:     client,
		cache:      cache,
		generation: generation,
	}
}

// withLeasedAccount executes fn against a leased FlowMusic account with automatic
// 401 single-refresh retry, 402 credit failover, 429 cooldown failover, and 403 failover.
func (s *StudioService) withLeasedAccount(ctx context.Context, leaseTTL time.Duration, fn func(account *domain.Account, release func()) error) error {
	return s.withPreferredAccount(ctx, "", leaseTTL, true, fn)
}

func (s *StudioService) withPreferredAccount(ctx context.Context, preferredClipID string, leaseTTL time.Duration, requireCredits bool, fn func(account *domain.Account, release func()) error) error {
	var preferredAccountID int64
	if clipID := strings.TrimSpace(preferredClipID); clipID != "" && s.db != nil {
		if ownerID, ok, err := s.db.GetClipOwner(ctx, clipID); err == nil && ok && ownerID > 0 {
			preferredAccountID = ownerID
		}
	}
	excluded := map[int64]struct{}{}
	refreshedOnce := map[int64]bool{}
	var lastErr error
	for {
		account, release, err := s.accounts.AcquirePreferredLease(ctx, preferredAccountID, excluded, leaseTTL, requireCredits)
		preferredAccountID = 0
		if err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}
		var releaseOnce sync.Once
		safeRelease := func() { releaseOnce.Do(release) }
		retry, iterErr := func() (bool, error) {
			// Always quarantine/refresh failed accounts BEFORE releasing the lease so
			// concurrent waiters cannot immediately re-lease a 402/429/403 account.
			defer safeRelease()
			err := fn(account, safeRelease)
			if err == nil {
				return false, nil
			}
			if isInsufficientCreditsFailure(err) {
				s.accounts.MarkAccountOutOfCredits(ctx, account.ID)
				excluded[account.ID] = struct{}{}
				lastErr = err
				return true, nil
			}
			if retryAfter, limited := isRateLimitFailure(err); limited {
				s.accounts.MarkAccountCooldown(account.ID, retryAfter)
				excluded[account.ID] = struct{}{}
				lastErr = err
				return true, nil
			}
			if isUnauthorizedFailure(err) {
				if !refreshedOnce[account.ID] && canRefreshAccount(*account) {
					refreshedOnce[account.ID] = true
					refreshed, refreshErr := s.accounts.RefreshAccountForUnauthorized(ctx, account.ID, firstNonEmpty(account.AT, account.FlowBearer))
					if refreshErr == nil && refreshed != nil && hasCurrentFlowBearer(*refreshed, time.Now().UTC()) {
						preferredAccountID = account.ID
						return true, nil
					}
				}
				excluded[account.ID] = struct{}{}
				lastErr = err
				return true, nil
			}
			if isForbiddenFailure(err) {
				s.accounts.MarkAccountCooldown(account.ID, 30*time.Second)
				excluded[account.ID] = struct{}{}
				lastErr = err
				return true, nil
			}
			return false, err
		}()
		if !retry {
			return iterErr
		}
	}
}

// withReadAccount executes read-only metadata, discovery, or library requests against
// an active account WITHOUT consuming a generation concurrency lease slot.
func (s *StudioService) withReadAccount(ctx context.Context, preferredClipID string, fn func(account *domain.Account) error) error {
	var preferredAccountID int64
	if clipID := strings.TrimSpace(preferredClipID); clipID != "" && s.db != nil {
		if ownerID, ok, err := s.db.GetClipOwner(ctx, clipID); err == nil && ok && ownerID > 0 {
			preferredAccountID = ownerID
		}
	}
	var excluded map[int64]struct{}
	var refreshedOnce map[int64]bool
	var lastErr error
	for {
		account, err := s.accounts.AcquireReadAccount(ctx, preferredAccountID, excluded)
		preferredAccountID = 0
		if err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}
		err = fn(account)
		if err == nil {
			return nil
		}
		if retryAfter, limited := isRateLimitFailure(err); limited {
			s.accounts.MarkAccountCooldown(account.ID, retryAfter)
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isUnauthorizedFailure(err) {
			if (refreshedOnce == nil || !refreshedOnce[account.ID]) && canRefreshAccount(*account) {
				if refreshedOnce == nil {
					refreshedOnce = make(map[int64]bool, 2)
				}
				refreshedOnce[account.ID] = true
				refreshed, refreshErr := s.accounts.RefreshAccountForUnauthorized(ctx, account.ID, firstNonEmpty(account.AT, account.FlowBearer))
				if refreshErr == nil && refreshed != nil && hasCurrentFlowBearer(*refreshed, time.Now().UTC()) {
					preferredAccountID = account.ID
					continue
				}
			}
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isForbiddenFailure(err) {
			s.accounts.MarkAccountCooldown(account.ID, 30*time.Second)
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		return err
	}
}

// GenerateMusic handles both Direct Tool-Call generation, Mono protocol chat,
// and standard Classic chat generation.
func (s *StudioService) GenerateMusic(ctx context.Context, req StudioGenerateRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	protocol := strings.ToLower(strings.TrimSpace(req.Protocol))
	if req.Model == "" {
		req.Model = domain.DefaultGenerationModelID
	}
	if err := validateRegionEdits(req.RegionEdits); err != nil {
		return GenerationOutput{}, err
	}
	if err := validatePromptStrength(req.PromptStrength); err != nil {
		return GenerationOutput{}, err
	}
	if req.BPM < 0 || req.BPM > 300 {
		return GenerationOutput{}, fmt.Errorf("%w: bpm must be between 0 and 300", ErrInvalidInput)
	}
	if req.DurationSeconds < 0 || req.DurationSeconds > 600 {
		return GenerationOutput{}, fmt.Errorf("%w: duration_seconds must be between 0 and 600", ErrInvalidInput)
	}
	if req.DurationS != nil && (math.IsNaN(*req.DurationS) || math.IsInf(*req.DurationS, 0) || *req.DurationS < 0 || *req.DurationS > 600) {
		return GenerationOutput{}, fmt.Errorf("%w: duration_s must be between 0 and 600", ErrInvalidInput)
	}
	if err := CheckCreditBudget(EstimateMusicCredits(req.Model, ""), req.MaxCredits); err != nil {
		return GenerationOutput{}, err
	}
	spec := flowModelSpec(req.Model)
	if mode == "" || mode == "chat" {
		if protocol == "mono" {
			return s.generateMonoChat(ctx, req, onProgress)
		}
		if !spec.Direct &&
			strings.TrimSpace(req.ConversationID) == "" &&
			strings.TrimSpace(req.SongPlanID) == "" &&
			strings.TrimSpace(req.NegativePrompt) == "" &&
			strings.TrimSpace(req.Instruction) == "" &&
			len(req.ReferenceClipIDs) == 0 &&
			len(req.RegionEdits) == 0 &&
			req.BPM == 0 &&
			req.effectiveDurationSeconds() == 0 &&
			!req.Instrumental &&
			req.Seed == nil &&
			req.PromptStrength == nil &&
			req.ImageID == "" &&
			strings.TrimSpace(req.Title) == "" &&
			strings.TrimSpace(req.Lyrics) == "" {
			return s.generation.GenerateWithProgress(ctx, req.Prompt, req.Model, onProgress)
		}
		// Rich structured fields, direct model, song_plan_id, or explicit conversation_id -> run direct tool-call pipeline automatically!
		mode = "direct"
	}
	if mode == "direct" || mode == "tool-call" || mode == "tool_call" {
		return s.generateDirectToolCall(ctx, req, protocol == "mono", onProgress)
	}
	return s.generation.GenerateWithProgress(ctx, req.Prompt, req.Model, onProgress)
}

// WriteSongPlan invokes Lyria 4's lyria__write_song_plan directly so callers can inspect or
// curate the structured song plan before invoking /v1/music/generate with song_plan_id.
func (s *StudioService) WriteSongPlan(ctx context.Context, req StudioSongPlanRequest) (StudioSongPlanResult, error) {
	if err := validateRegionEdits(req.RegionEdits); err != nil {
		return StudioSongPlanResult{}, err
	}
	if req.BPM < 0 || req.BPM > 300 {
		return StudioSongPlanResult{}, fmt.Errorf("%w: bpm must be between 0 and 300", ErrInvalidInput)
	}
	if req.DurationSeconds < 0 || req.DurationSeconds > 600 {
		return StudioSongPlanResult{}, fmt.Errorf("%w: duration_seconds must be between 0 and 600", ErrInvalidInput)
	}
	if req.DurationS != nil && (math.IsNaN(*req.DurationS) || math.IsInf(*req.DurationS, 0) || *req.DurationS < 0 || *req.DurationS > 600) {
		return StudioSongPlanResult{}, fmt.Errorf("%w: duration_s must be between 0 and 600", ErrInvalidInput)
	}
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.Lyrics) == "" && len(req.ReferenceClipIDs) == 0 {
		return StudioSongPlanResult{}, fmt.Errorf("%w: prompt, lyrics, or reference_clip_ids is required", ErrInvalidInput)
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = "lyria-4"
	}
	modelSpec := flowModelSpec(model)
	if !strings.EqualFold(modelSpec.SelectedModel, "Lyria 4") {
		return StudioSongPlanResult{}, fmt.Errorf("%w: song-plan requires a Lyria 4 model (got %q)", ErrInvalidInput, model)
	}
	genReq := StudioGenerateRequest{
		Prompt:           req.Prompt,
		Model:            modelSpec.ID,
		Title:            req.Title,
		Lyrics:           req.Lyrics,
		NegativePrompt:   req.NegativePrompt,
		BPM:              req.BPM,
		DurationSeconds:  req.DurationSeconds,
		DurationS:        req.DurationS,
		Instrumental:     req.Instrumental,
		ReferenceClipIDs: req.ReferenceClipIDs,
		RegionEdits:      req.RegionEdits,
	}
	refIDs := req.ReferenceClipIDs
	if refIDs == nil {
		refIDs = []string{}
	}
	regions := make([]map[string]any, 0, len(req.RegionEdits))
	for _, r := range req.RegionEdits {
		regions = append(regions, map[string]any{"start_s": r.StartS, "end_s": r.EndS})
	}
	planArgs := map[string]any{
		"user_intent":        buildDirectUserIntent(genReq),
		"reference_clip_ids": refIDs,
		"region_edits":       regions,
	}
	if strings.TrimSpace(req.Lyrics) != "" && !req.Instrumental {
		planArgs["lyrics"] = strings.TrimSpace(req.Lyrics)
	}
	if strings.TrimSpace(req.Title) != "" {
		planArgs["title"] = strings.TrimSpace(req.Title)
	}
	var preferredClipID string
	if len(refIDs) > 0 {
		preferredClipID = refIDs[0]
	}
	mono := strings.EqualFold(strings.TrimSpace(req.Protocol), "mono")
	var out StudioSongPlanResult
	err := s.withPreferredAccount(ctx, preferredClipID, 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		convID, jobID, err := s.client.SendToolCall(ctx, *account, strings.TrimSpace(req.ConversationID), "lyria__write_song_plan", planArgs, modelSpec.ID, mono)
		if err != nil {
			return err
		}
		planRes, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		if planRes.ConversationID != "" {
			convID = planRes.ConversationID
		}
		if planRes.SongPlanID == "" {
			if detail := planRes.FailureDetail(); detail != "" {
				return fmt.Errorf("lyria__write_song_plan did not return song_plan_id (%s)", detail)
			}
			return fmt.Errorf("lyria__write_song_plan did not return song_plan_id")
		}
		out = StudioSongPlanResult{
			SongPlanID:     planRes.SongPlanID,
			ConversationID: convID,
			JobID:          jobID,
			Title:          getString(planRes.ReturnContent, "title"),
			Lyrics:         getString(planRes.ReturnContent, "lyrics"),
			SoundPrompt:    getString(planRes.ReturnContent, "sound_prompt"),
			Focus:          getString(planRes.ReturnContent, "focus"),
			Model:          modelSpec.ID,
			Plan:           planRes.ReturnContent,
		}
		return nil
	})
	return out, err
}

// EditMusic runs Extend / Replace (Inpaint) / Cover / Stem / Translate / Modify via Lyria 4,
// or 0-credit Trim / TempoShift via audio__apply_effect.
func (s *StudioService) EditMusic(ctx context.Context, req StudioEditRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	refClipIDs := req.effectiveReferenceClipIDs()
	if len(refClipIDs) == 0 {
		return GenerationOutput{}, fmt.Errorf("%w: reference_clip_id or reference_clip_ids is required", ErrInvalidInput)
	}
	clipID := refClipIDs[0]
	editMode := strings.ToLower(strings.TrimSpace(req.EditMode))
	if editMode == "" {
		editMode = "cover"
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = "lyria-4"
	}
	if err := CheckCreditBudget(EstimateMusicCredits(model, editMode), req.MaxCredits); err != nil {
		return GenerationOutput{}, err
	}
	if editMode == "trim" {
		var startS, endS float64
		switch {
		case req.StartS != nil && req.EndS != nil:
			startS, endS = *req.StartS, *req.EndS
		case len(req.RegionEdits) > 0:
			startS, endS = req.RegionEdits[0].StartS, req.RegionEdits[0].EndS
		default:
			return GenerationOutput{}, fmt.Errorf("%w: start_s and end_s (or region_edits[0]) are required for trim edit", ErrInvalidInput)
		}
		return s.TrimClip(ctx, clipID, startS, endS, req.Title, onProgress)
	}
	if editMode == "tempo" || editMode == "speed" {
		speed := 1.0
		if req.Speed != nil {
			speed = *req.Speed
		}
		semitones := 0.0
		if req.Semitones != nil {
			semitones = *req.Semitones
		}
		return s.TempoShiftClip(ctx, clipID, speed, semitones, req.Title, onProgress)
	}
	if editMode == "modify" {
		modifyPrompt := firstNonEmpty(strings.TrimSpace(req.Prompt), strings.TrimSpace(req.Instruction))
		return s.ModifyClip(ctx, clipID, modifyPrompt, req.Title, onProgress)
	}
	if err := validatePromptStrength(req.PromptStrength); err != nil {
		return GenerationOutput{}, err
	}
	genReq := StudioGenerateRequest{
		Prompt:           req.Prompt,
		NegativePrompt:   req.NegativePrompt,
		Model:            model,
		Mode:             "direct",
		Protocol:         req.Protocol,
		ConversationID:   req.ConversationID,
		Title:            req.Title,
		Lyrics:           req.Lyrics,
		BPM:              req.BPM,
		Instrumental:     req.Instrumental,
		ReferenceClipIDs: refClipIDs,
		Seed:             req.Seed,
		Instruction:      req.Instruction,
		MaxCredits:       req.MaxCredits,
	}
	switch editMode {
	case "replace", "inpaint":
		regionEdits := req.RegionEdits
		if len(regionEdits) == 0 && req.StartS != nil && req.EndS != nil {
			regionEdits = []RegionEdit{{StartS: *req.StartS, EndS: *req.EndS}}
		}
		if len(regionEdits) == 0 {
			return GenerationOutput{}, fmt.Errorf("%w: region_edits [{start_s, end_s}] or start_s/end_s is required for replace/inpaint edit", ErrInvalidInput)
		}
		if err := validateRegionEdits(regionEdits); err != nil {
			return GenerationOutput{}, err
		}
		genReq.RegionEdits = regionEdits
		strength := 1.0
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	case "extend":
		extendS := req.ExtendS
		if extendS < 0 || extendS > 307 {
			return GenerationOutput{}, fmt.Errorf("%w: extend_s must be between 0 and 307", ErrInvalidInput)
		}
		if extendS == 0 {
			extendS = 30
		}
		startS := 0.0
		if req.ExtendFromS != nil {
			if *req.ExtendFromS < 0 {
				return GenerationOutput{}, fmt.Errorf("%w: extend_from_s must be >= 0", ErrInvalidInput)
			}
			startS = *req.ExtendFromS
		} else if req.StartS != nil {
			if *req.StartS < 0 {
				return GenerationOutput{}, fmt.Errorf("%w: start_s must be >= 0", ErrInvalidInput)
			}
			startS = *req.StartS
		} else if req.ClipDurationS > 2 {
			startS = req.ClipDurationS - 2
		}
		genReq.RegionEdits = []RegionEdit{{StartS: startS, EndS: startS + extendS}}
		strength := 1.0
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	case "cover", "remix":
		strength := 0.5
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		if strength < 0.01 {
			strength = 0.01
		}
		genReq.PromptStrength = &strength
	case "stem", "replace_stem", "isolate_stem":
		if strings.TrimSpace(genReq.Instruction) == "" {
			genReq.Instruction = firstNonEmpty(strings.TrimSpace(req.Prompt), "Edit the requested stem while preserving the rest of the arrangement")
		}
		if len(req.RegionEdits) > 0 {
			if err := validateRegionEdits(req.RegionEdits); err != nil {
				return GenerationOutput{}, err
			}
			genReq.RegionEdits = req.RegionEdits
		}
		strength := 0.85
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	case "translate", "translate_lyrics":
		if strings.TrimSpace(genReq.Instruction) == "" {
			genReq.Instruction = firstNonEmpty(strings.TrimSpace(req.Prompt), "Translate vocals while preserving the original melody, arrangement, and vocal energy")
		}
		strength := 0.8
		if req.PromptStrength != nil {
			strength = *req.PromptStrength
		}
		genReq.PromptStrength = &strength
	default:
		return GenerationOutput{}, fmt.Errorf("%w: unsupported edit_mode %q (allowed: extend, replace, cover, stem, translate, modify, trim, tempo)", ErrInvalidInput, req.EditMode)
	}
	return s.generateDirectToolCall(ctx, genReq, strings.EqualFold(req.Protocol, "mono"), onProgress)
}

func buildDirectUserIntent(req StudioGenerateRequest) string {
	parts := []string{}
	if p := collapsePromptWhitespace(req.Prompt); p != "" {
		parts = append(parts, p)
	}
	if req.BPM > 0 {
		parts = append(parts, fmt.Sprintf("%d bpm", req.BPM))
	}
	if dur := req.effectiveDurationSeconds(); dur > 0 {
		mins := dur / 60
		secs := dur % 60
		parts = append(parts, fmt.Sprintf("length %d:%02d", mins, secs))
	}
	if req.Instrumental {
		parts = append(parts, "instrumental, no vocals")
	}
	if neg := collapsePromptWhitespace(req.NegativePrompt); neg != "" {
		parts = append(parts, fmt.Sprintf("avoid: %s", neg))
	}
	if len(parts) == 0 {
		if strings.TrimSpace(req.Lyrics) != "" && !req.Instrumental {
			return "A song with these lyrics"
		}
		return "uplifting studio instrumental"
	}
	return strings.Join(parts, ", ")
}

func (s *StudioService) startStudioRequestLog(ctx context.Context, operation string, req StudioGenerateRequest) (int64, []byte, time.Time) {
	start := time.Now()
	reqPayload, _ := json.Marshal(map[string]any{
		"prompt":           req.Prompt,
		"model":            req.Model,
		"mode":             req.Mode,
		"protocol":         req.Protocol,
		"song_plan_id":     req.SongPlanID,
		"duration_seconds": req.effectiveDurationSeconds(),
		"bpm":              req.BPM,
		"instrumental":     req.Instrumental,
		"reference_clips":  len(req.ReferenceClipIDs),
	})
	if s.db == nil {
		return 0, reqPayload, start
	}
	logID, _ := s.db.CreateRequestLog(ctx, domain.RequestLog{
		Operation:   operation,
		RequestBody: string(reqPayload),
		StatusCode:  102,
		StatusText:  "running",
		Progress:    1,
	})
	return logID, reqPayload, start
}

func (s *StudioService) finishStudioRequestLog(ctx context.Context, logID int64, accountID int64, reqPayload []byte, start time.Time, out GenerationOutput, err error) {
	if s.db == nil || logID <= 0 {
		return
	}
	writeCtx := ctx
	var cancel context.CancelFunc
	if ctx.Err() != nil {
		writeCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	var accPtr *int64
	if accountID > 0 {
		id := accountID
		accPtr = &id
	}
	if err != nil {
		errText := err.Error()
		resp, _ := json.Marshal(map[string]any{"error": errText})
		statusCode := 500
		statusText := "failed"
		if errors.Is(err, context.Canceled) {
			statusCode = 499
			statusText = "canceled"
		} else if errors.Is(err, context.DeadlineExceeded) {
			statusCode = 504
			statusText = "timeout"
		} else if errors.Is(err, ErrInvalidInput) || IsModerationError(err) {
			statusCode = 400
		} else if errors.Is(err, ErrCreditBudgetExceeded) {
			statusCode = 402
		} else if code, ok := UpstreamStatusCode(err); ok {
			statusCode = code
		} else if _, ok := IsUpstreamStreamError(err); ok {
			statusCode = 502
		}
		_ = s.db.UpdateRequestLog(writeCtx, logID, domain.RequestLog{
			AccountID:       accPtr,
			RequestBody:     string(reqPayload),
			ResponseBody:    string(resp),
			ResponseExcerpt: truncate(string(resp), 2048),
			StatusCode:      statusCode,
			DurationMS:      time.Since(start).Milliseconds(),
			StatusText:      statusText,
			Progress:        100,
			ErrorSummary:    errText,
		})
		return
	}
	respPayload, _ := json.Marshal(out)
	_ = s.db.UpdateRequestLog(writeCtx, logID, domain.RequestLog{
		AccountID:       accPtr,
		RequestBody:     string(reqPayload),
		ResponseBody:    string(respPayload),
		ResponseExcerpt: truncate(string(respPayload), 2048),
		StatusCode:      200,
		DurationMS:      time.Since(start).Milliseconds(),
		StatusText:      "success",
		Progress:        100,
	})
}

func (s *StudioService) generateDirectToolCall(ctx context.Context, req StudioGenerateRequest, mono bool, onProgress ProgressFunc) (GenerationOutput, error) {
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "直调模式（Tool-Call）音乐生成已启动", 0)
	modelSpec := flowModelSpec(req.Model)
	isLyria4 := strings.EqualFold(modelSpec.SelectedModel, "Lyria 4")
	logID, reqPayload, logStart := s.startStudioRequestLog(ctx, "music.generate.direct", req)

	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	var preferredClipID string
	if len(req.ReferenceClipIDs) > 0 {
		preferredClipID = req.ReferenceClipIDs[0]
	}
	err := s.withPreferredAccount(ctx, preferredClipID, runtime.Timeout, true, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		activeConvID := strings.TrimSpace(req.ConversationID)
		stopIfCanceled := func(err error) {
			if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && activeConvID != "" {
				accCopy := *account
				cid := activeConvID
				go func() {
					stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = s.client.StopConversation(stopCtx, accCopy, cid, mono)
				}()
			}
		}

		userIntent := buildDirectUserIntent(req)
		var lastToolRes ToolCallStreamResult
		if isLyria4 {
			songPlanID := strings.TrimSpace(req.SongPlanID)
			var planRes ToolCallStreamResult
			if songPlanID == "" {
				// Step 1: lyria__write_song_plan
				emit("planning", "直调 lyria__write_song_plan 生成歌曲方案...", 15)
				refIDs := req.ReferenceClipIDs
				if refIDs == nil {
					refIDs = []string{}
				}
				regions := make([]map[string]any, 0, len(req.RegionEdits))
				for _, r := range req.RegionEdits {
					regions = append(regions, map[string]any{"start_s": r.StartS, "end_s": r.EndS})
				}
				planArgs := map[string]any{
					"user_intent":        userIntent,
					"reference_clip_ids": refIDs,
					"region_edits":       regions,
				}
				if strings.TrimSpace(req.Lyrics) != "" && !req.Instrumental {
					planArgs["lyrics"] = strings.TrimSpace(req.Lyrics)
				}
				if strings.TrimSpace(req.Title) != "" {
					planArgs["title"] = strings.TrimSpace(req.Title)
				}
				convID, planJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "lyria__write_song_plan", planArgs, req.Model, mono)
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				if convID != "" {
					activeConvID = convID
				}
				planRes, err = s.client.StreamToolCallResult(ctx, *account, planJobID, func(ev ConversationStreamEvent) {
					for _, m := range ev.ProgressMessages() {
						emit("planning", m, 25)
					}
				})
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				if planRes.ConversationID != "" {
					activeConvID = planRes.ConversationID
				}
				songPlanID = strings.TrimSpace(planRes.SongPlanID)
				if songPlanID == "" {
					if detail := planRes.FailureDetail(); detail != "" {
						return fmt.Errorf("lyria__write_song_plan did not return song_plan_id (%s)", detail)
					}
					return fmt.Errorf("lyria__write_song_plan did not return song_plan_id")
				}
			}
			emit("generating", fmt.Sprintf("歌曲方案就绪 (%s)，直调 lyria__generate_song...", songPlanID), 35)
			if s.db != nil && logID > 0 {
				_ = s.db.UpdateRequestLogProgress(ctx, logID, "generating", 40)
			}

			// Step 2: lyria__generate_song
			strength := 1.0
			if req.PromptStrength != nil {
				strength = *req.PromptStrength
			}
			genArgs := map[string]any{
				"song_plan_id":    songPlanID,
				"prompt_strength": strength,
			}
			if req.Seed != nil {
				genArgs["seed"] = *req.Seed
			}
			if strings.TrimSpace(req.Instruction) != "" {
				genArgs["instruction"] = strings.TrimSpace(req.Instruction)
			}
			if strings.TrimSpace(req.ImageID) != "" {
				genArgs["image_id"] = strings.TrimSpace(req.ImageID)
			}
			convID2, genJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "lyria__generate_song", genArgs, req.Model, mono)
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			if convID2 != "" {
				activeConvID = convID2
			}
			output.JobID = genJobID
			genRes, err := s.client.StreamToolCallResult(ctx, *account, genJobID, func(ev ConversationStreamEvent) {
				for _, m := range ev.ProgressMessages() {
					emit("upstream_stream", m, 45)
				}
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			lastToolRes = genRes
			output.ConversationID = activeConvID
			output.RawEvents = append(planRes.RawEvents, genRes.RawEvents...)
			output.OperationIDs = uniqueStrings(append(planRes.OperationIDs, genRes.OperationIDs...))
			output.ClipIDs = uniqueStrings(append(planRes.ClipIDs, genRes.ClipIDs...))
		} else {
			// Classic Lyria 3.5 direct tool call: optional lyrics__register -> audio__create_song
			var lyricsID string
			if strings.TrimSpace(req.Lyrics) != "" && !req.Instrumental {
				emit("planning", "直调 lyrics__register 注册自定义歌词...", 15)
				convID, lyrJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "lyrics__register", map[string]any{
					"lyrics": strings.TrimSpace(req.Lyrics),
				}, req.Model, mono)
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				if convID != "" {
					activeConvID = convID
				}
				lyrRes, err := s.client.StreamToolCallResult(ctx, *account, lyrJobID, nil)
				if err != nil {
					stopIfCanceled(err)
					return err
				}
				if lyrRes.ConversationID != "" {
					activeConvID = lyrRes.ConversationID
				}
				lyricsID = lyrRes.LyricsID
			}
			emit("generating", "直调 audio__create_song 生成歌曲...", 30)
			if s.db != nil && logID > 0 {
				_ = s.db.UpdateRequestLogProgress(ctx, logID, "generating", 40)
			}
			songArgs := map[string]any{
				"sound_prompt": userIntent,
			}
			if lyricsID != "" {
				songArgs["lyrics_id"] = lyricsID
			}
			if strings.TrimSpace(req.Title) != "" {
				songArgs["title"] = strings.TrimSpace(req.Title)
			}
			if req.Seed != nil {
				songArgs["seed"] = *req.Seed
			}
			if strings.TrimSpace(req.ImageID) != "" {
				songArgs["image_id"] = strings.TrimSpace(req.ImageID)
			}
			convID2, genJobID, err := s.client.SendToolCall(ctx, *account, activeConvID, "audio__create_song", songArgs, req.Model, mono)
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			if convID2 != "" {
				activeConvID = convID2
			}
			output.JobID = genJobID
			genRes, err := s.client.StreamToolCallResult(ctx, *account, genJobID, func(ev ConversationStreamEvent) {
				for _, m := range ev.ProgressMessages() {
					emit("upstream_stream", m, 45)
				}
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			lastToolRes = genRes
			output.ConversationID = activeConvID
			output.RawEvents = genRes.RawEvents
			output.OperationIDs = genRes.OperationIDs
			output.ClipIDs = genRes.ClipIDs
		}

		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			emit("polling", "按 operation_id 轮询歌曲生成状态...", 55)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 60)
			})
			if err != nil {
				stopIfCanceled(err)
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			if detail := lastToolRes.FailureDetail(); detail != "" {
				return fmt.Errorf("direct tool-call completed without clip_ids (%s)", detail)
			}
			return fmt.Errorf("direct tool-call completed without clip_ids")
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		emit("clips_loading", "获取歌曲素材信息...", 70)
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), func(stage, msg string) {
			emit(stage, msg, 65)
		})
		if err != nil {
			return err
		}
		// Release account slot BEFORE media caching!
		release()
		rawClips = clips
		_ = s.db.RecordAccountGenerationResult(context.Background(), account.ID, "music", true)
		return nil
	})
	if err != nil {
		s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, err)
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, err)
		return output, err
	}
	output.Clips = builtClips
	s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, nil)
	emit("completed", "直调音乐生成完成", 100)
	return output, nil
}

func (s *StudioService) generateMonoChat(ctx context.Context, req StudioGenerateRequest, onProgress ProgressFunc) (GenerationOutput, error) {
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "Mono 协议音乐生成任务已启动", 0)
	logID, reqPayload, logStart := s.startStudioRequestLog(ctx, "music.generate.mono", req)
	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	err := s.withLeasedAccount(ctx, runtime.Timeout, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		emit("conversation_starting", "提交 Mono 会话请求...", 10)
		startRes, err := s.client.StartMonoConversation(ctx, *account, strings.TrimSpace(req.ConversationID), req.Prompt, req.Model)
		if err != nil {
			return err
		}
		convID := startRes.ConversationID
		output.ConversationID = convID
		output.JobID = firstNonEmpty(startRes.JobID, convID)
		emit("streaming", "连接 Mono 持久类型化 SSE 流...", 25)
		if s.db != nil && logID > 0 {
			_ = s.db.UpdateRequestLogProgress(ctx, logID, "streaming", 30)
		}
		streamRes, err := s.client.StreamMonoConversation(ctx, *account, convID, func(stage, msg string) {
			emit(stage, msg, 40)
		})
		if err != nil {
			if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && convID != "" {
				accCopy := *account
				go func() {
					stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = s.client.StopConversation(stopCtx, accCopy, convID, true)
				}()
			}
			return err
		}
		output.RawEvents = streamRes.RawEvents
		output.OperationIDs = uniqueStrings(append(startRes.OperationIDs, streamRes.OperationIDs...))
		output.ClipIDs = uniqueStrings(append(startRes.ClipIDs, streamRes.ClipIDs...))
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) == 0 && convID != "" {
			if running, rErr := s.client.GetConversationRunningJob(ctx, *account, convID); rErr == nil && len(running) > 0 {
				output.OperationIDs = uniqueStrings(append(output.OperationIDs, findOperationIDs(running)...))
				output.ClipIDs = uniqueStrings(append(output.ClipIDs, findClipIDs(running)...))
			}
		}
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			emit("polling", "轮询 Mono 异步生歌状态...", 55)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 60)
			})
			if err != nil {
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			if reply := strings.TrimSpace(streamRes.AssistantText); reply != "" {
				return fmt.Errorf("mono conversation (%s) returned no clip_ids; producer replied: %s", convID, truncate(reply, 240))
			}
			return fmt.Errorf("mono conversation (%s) returned no clip_ids", convID)
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		emit("clips_loading", "获取歌曲素材信息...", 70)
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), func(stage, msg string) {
			emit(stage, msg, 65)
		})
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		_ = s.db.RecordAccountGenerationResult(context.Background(), account.ID, "music", true)
		return nil
	})
	if err != nil {
		s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, err)
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, err)
		return output, err
	}
	output.Clips = builtClips
	s.finishStudioRequestLog(ctx, logID, output.AccountID, reqPayload, logStart, output, nil)
	emit("completed", "Mono 音乐生成完成", 100)
	return output, nil
}

// ConvertClipFormat invokes FlowMusic's 0-credit audio__convert_format tool to convert a clip
// into another container format (mp3, wav, m4a, flac, ogg).
func (s *StudioService) ConvertClipFormat(ctx context.Context, clipID, format, title string) (GenerationOutput, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	ext := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(format), "."))
	switch ext {
	case "mp3", "wav", "m4a", "flac", "ogg":
	default:
		return GenerationOutput{}, fmt.Errorf("%w: unsupported target format %q (allowed: mp3, wav, m4a, flac, ogg)", ErrInvalidInput, format)
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	err := s.withPreferredAccount(ctx, clipID, runtime.Timeout, false, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		args := map[string]any{
			"clip_id":       clipID,
			"output_format": map[string]any{"extension": ext},
		}
		if strings.TrimSpace(title) != "" {
			args["title"] = strings.TrimSpace(title)
		}
		convID, jobID, err := s.client.SendToolCall(ctx, *account, "", "audio__convert_format", args, "lyria-4", false)
		if err != nil {
			return err
		}
		output.ConversationID = convID
		output.JobID = jobID
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		if res.ConversationID != "" {
			output.ConversationID = res.ConversationID
		}
		output.RawEvents = res.RawEvents
		output.OperationIDs = res.OperationIDs
		for _, cid := range res.ClipIDs {
			if cid != "" && cid != clipID {
				output.ClipIDs = appendUnique(output.ClipIDs, cid)
			}
		}
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), nil)
			if err != nil {
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			if ext == "mp3" || ext == "wav" {
				// Every FlowMusic clip natively provides 48kHz WAV (wav_url) and MP3 (audio_url),
				// so fall back to the source clip when upstream audio__convert_format yields no new clip.
				output.ClipIDs = []string{clipID}
			} else {
				return fmt.Errorf("audio__convert_format completed without result_clip_id")
			}
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), nil)
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, nil)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	return output, nil
}

// SplitStems fetches separated stems for a clip, decodes Base64 M4A audio in parallel,
// and caches each stem into local/S3 storage so browsers can play/download directly.
func (s *StudioService) SplitStems(ctx context.Context, clipID string, includeBase64 bool) ([]StemOutput, error) {
	var rawStems map[string]string
	err := s.withPreferredAccount(ctx, clipID, 2*time.Minute, false, func(account *domain.Account, release func()) error {
		stems, err := s.client.GetClipStems(ctx, *account, clipID)
		if err != nil {
			return err
		}
		release()
		rawStems = stems
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(rawStems) == 0 {
		return []StemOutput{}, nil
	}
	names := make([]string, 0, len(rawStems))
	for name := range rawStems {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]StemOutput, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		b64 := rawStems[name]
		wg.Add(1)
		go func(idx int, stemName, encoded string) {
			defer wg.Done()
			decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
			if err != nil {
				decoded, err = base64.RawStdEncoding.DecodeString(strings.TrimSpace(encoded))
			}
			item := StemOutput{
				Name:        stemName,
				ContentType: "audio/mp4",
			}
			if err == nil && len(decoded) > 0 {
				item.Size = int64(len(decoded))
				if s.cache != nil {
					if ref, cacheErr := s.cache.CacheBytes(ctx, fmt.Sprintf("stem-%s-%s", clipID, stemName), ".m4a", "audio/mp4", decoded); cacheErr == nil {
						item.URL = ref.URL
					}
				}
			}
			if includeBase64 || item.URL == "" {
				item.Base64 = encoded
			}
			out[idx] = item
		}(i, name, b64)
	}
	wg.Wait()
	return out, nil
}

// DownloadClipAudio opens a proxied upstream audio download stream.
// The returned cleanup function MUST be called after copying the body.
func (s *StudioService) DownloadClipAudio(ctx context.Context, clipID, format string) (*http.Response, func(), error) {
	return s.openPreferredStream(ctx, clipID, func(account domain.Account) (*http.Response, error) {
		return s.client.DownloadClipAudio(ctx, account, clipID, format)
	})
}

// BatchDownloadClips opens a proxied upstream batch-download stream (typically ZIP).
// The returned cleanup function MUST be called after copying the body.
func (s *StudioService) BatchDownloadClips(ctx context.Context, clipIDs []string, format string) (*http.Response, func(), error) {
	var preferredClipID string
	if len(clipIDs) > 0 {
		preferredClipID = clipIDs[0]
	}
	return s.openPreferredStream(ctx, preferredClipID, func(account domain.Account) (*http.Response, error) {
		return s.client.BatchDownloadClips(ctx, account, clipIDs, format)
	})
}

func (s *StudioService) openPreferredStream(ctx context.Context, preferredClipID string, openFn func(domain.Account) (*http.Response, error)) (*http.Response, func(), error) {
	var preferredAccountID int64
	if strings.TrimSpace(preferredClipID) != "" && s.db != nil {
		if ownerID, ok, err := s.db.GetClipOwner(ctx, preferredClipID); err == nil && ok && ownerID > 0 {
			preferredAccountID = ownerID
		}
	}
	var excluded map[int64]struct{}
	var refreshedOnce map[int64]bool
	var lastErr error
	for {
		account, err := s.accounts.AcquireReadAccount(ctx, preferredAccountID, excluded)
		preferredAccountID = 0
		if err != nil {
			if lastErr != nil {
				return nil, func() {}, lastErr
			}
			return nil, func() {}, err
		}
		resp, err := openFn(*account)
		if err == nil {
			var closed atomic.Bool
			cleanup := func() {
				if closed.CompareAndSwap(false, true) {
					_ = resp.Body.Close()
				}
			}
			return resp, cleanup, nil
		}
		if retryAfter, limited := isRateLimitFailure(err); limited {
			s.accounts.MarkAccountCooldown(account.ID, retryAfter)
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isUnauthorizedFailure(err) {
			if (refreshedOnce == nil || !refreshedOnce[account.ID]) && canRefreshAccount(*account) {
				if refreshedOnce == nil {
					refreshedOnce = make(map[int64]bool, 2)
				}
				refreshedOnce[account.ID] = true
				refreshed, refreshErr := s.accounts.RefreshAccountForUnauthorized(ctx, account.ID, firstNonEmpty(account.AT, account.FlowBearer))
				if refreshErr == nil && refreshed != nil && hasCurrentFlowBearer(*refreshed, time.Now().UTC()) {
					preferredAccountID = account.ID
					continue
				}
			}
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		if isForbiddenFailure(err) {
			s.accounts.MarkAccountCooldown(account.ID, 30*time.Second)
			if excluded == nil {
				excluded = make(map[int64]struct{}, 2)
			}
			excluded[account.ID] = struct{}{}
			lastErr = err
			continue
		}
		return nil, func() {}, err
	}
}

// UploadAudioAndConfirm uploads reference audio, polls FlowMusic's copyright/vocal
// safety check until complete, and confirms the upload when allowed.
func (s *StudioService) UploadAudioAndConfirm(ctx context.Context, filename, fileType string, data []byte, model string) (AudioUploadResult, error) {
	var out AudioUploadResult
	modelSpec := flowModelSpec(model)
	err := s.withLeasedAccount(ctx, 5*time.Minute, func(account *domain.Account, _ func()) error {
		up, err := s.client.UploadAudio(ctx, *account, filename, fileType, bytes.NewReader(data), modelSpec.SelectedModel)
		if err != nil {
			return err
		}
		if up.ClipID == "" {
			return fmt.Errorf("upload-audio returned empty clip_id")
		}
		deadline := time.Now().Add(3 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()

		check := up
		for time.Now().Before(deadline) {
			st, err := s.client.GetUploadCheckStatus(ctx, *account, up.ClipID, up.OperationID)
			if err == nil {
				check = st
				if !strings.EqualFold(st.Status, "pending") && st.Status != "" {
					break
				}
			}
			timer.Reset(1500 * time.Millisecond)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		if check.Decision != "" && !strings.EqualFold(check.Decision, "allowed") {
			out = check
			return fmt.Errorf("audio upload rejected by safety check (decision=%s, reason=%s)", check.Decision, check.Reason)
		}
		confirmed, err := s.client.ConfirmAudioUpload(ctx, *account, up.ClipID, up.OperationID)
		if err != nil {
			return err
		}
		confirmed.HasVocals = check.HasVocals
		confirmed.HasCIDMatch = check.HasCIDMatch
		confirmed.HasMinorVocals = check.HasMinorVocals
		if s.db != nil && strings.TrimSpace(confirmed.ClipID) != "" {
			_ = s.db.RecordClipOwner(context.WithoutCancel(ctx), confirmed.ClipID, account.ID)
		}
		out = confirmed
		return nil
	})
	return out, err
}

func (s *StudioService) RemoveVocals(ctx context.Context, clipID string, opts map[string]any) (map[string]any, error) {
	payload := make(map[string]any, len(opts)+1)
	for k, v := range opts {
		payload[k] = v
	}

	var out map[string]any
	var needStemsFallback bool
	err := s.withPreferredAccount(ctx, clipID, 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		opID := strings.TrimSpace(getString(payload, "operation_id"))
		if opID == "" {
			if clips, clipErr := s.client.GetClips(ctx, *account, []string{clipID}); clipErr == nil && len(clips) > 0 {
				if cidOp := strings.TrimSpace(clips[0].OperationID); cidOp != "" {
					payload["operation_id"] = cidOp
				}
			}
		}
		res, err := s.client.RemoveVocals(ctx, *account, clipID, payload)
		if err != nil {
			if shouldFallbackRemoveVocalsToStems(err) {
				needStemsFallback = true
				return nil
			}
			return err
		}
		out = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !needStemsFallback {
		return out, nil
	}

	stems, err := s.SplitStems(ctx, clipID, true)
	if err != nil {
		return nil, err
	}
	instrumental := make([]StemOutput, 0, len(stems))
	for _, stem := range stems {
		if !strings.Contains(strings.ToLower(stem.Name), "vocal") {
			instrumental = append(instrumental, stem)
		}
	}
	return map[string]any{
		"clip_id":            clipID,
		"method":             "stems_fallback",
		"has_vocals":         false,
		"instrumental_stems": instrumental,
		"stems":              stems,
	}, nil
}

func shouldFallbackRemoveVocalsToStems(err error) bool {
	status, ok := UpstreamStatusCode(err)
	if !ok {
		return false
	}
	switch status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusUnprocessableEntity:
		return true
	case http.StatusInternalServerError:
		msg := strings.ToLower(err.Error())
		return strings.Contains(msg, "unexpected operation type") ||
			strings.Contains(msg, "operation not found")
	default:
		return false
	}
}

func (s *StudioService) GetClipTranscription(ctx context.Context, clipID string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, clipID, func(account *domain.Account) error {
		var err error
		out, err = s.client.GetClipTranscriptionStatus(ctx, *account, clipID)
		return err
	})
	return out, err
}

func (s *StudioService) GenerateCoverImage(ctx context.Context, prompt string) (CoverImageResult, error) {
	var out CoverImageResult
	var accountProxyURL string
	err := s.withLeasedAccount(ctx, 2*time.Minute, func(account *domain.Account, release func()) error {
		accountProxyURL = account.ProxyURL
		res, err := s.client.GenerateCoverImage(ctx, *account, prompt, "clip")
		if err != nil {
			return err
		}
		release()
		out = res
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.ImageURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURLWithProxy(ctx, out.ImageURL, accountProxyURL); err == nil && ref.URL != "" {
			out.ImageURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GenerateVideo(ctx context.Context, req StudioVideoRequest) (VideoJobStatus, error) {
	var out VideoJobStatus
	var accountProxyURL string
	err := s.withLeasedAccount(ctx, 5*time.Minute, func(account *domain.Account, release func()) error {
		accountProxyURL = account.ProxyURL
		jobID, err := s.client.GenerateVideo(ctx, *account, req.ImageID, req.Prompt)
		if err != nil {
			return err
		}
		out = VideoJobStatus{JobID: jobID, Status: "generating"}
		if !req.Wait {
			return nil
		}
		deadline := time.Now().Add(4 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()
		for time.Now().Before(deadline) {
			st, err := s.client.GetVideoStatus(ctx, *account, jobID)
			if err == nil {
				out = st
				if strings.EqualFold(st.Status, "complete") || strings.EqualFold(st.Status, "failed") || strings.EqualFold(st.Status, "error") {
					break
				}
			}
			timer.Reset(2 * time.Second)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		release()
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.VideoURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURLWithProxy(ctx, out.VideoURL, accountProxyURL); err == nil && ref.URL != "" {
			out.VideoURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GenerateClipVideo(ctx context.Context, clipID string, opts map[string]any, wait bool) (VideoJobStatus, error) {
	var out VideoJobStatus
	var accountProxyURL string
	err := s.withPreferredAccount(ctx, clipID, 5*time.Minute, true, func(account *domain.Account, release func()) error {
		accountProxyURL = account.ProxyURL
		st, err := s.client.DownloadClipVideo(ctx, *account, clipID, opts)
		if err != nil {
			return err
		}
		out = st
		if !wait || st.VideoURL != "" || st.JobID == "" {
			return nil
		}
		deadline := time.Now().Add(4 * time.Minute)
		timer := time.NewTimer(0)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		defer timer.Stop()
		for time.Now().Before(deadline) {
			cur, err := s.client.GetClipVideoStatus(ctx, *account, st.JobID)
			if err == nil {
				out = cur
				if strings.EqualFold(cur.Status, "complete") || strings.EqualFold(cur.Status, "failed") {
					break
				}
			}
			timer.Reset(2 * time.Second)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		release()
		return nil
	})
	if err != nil {
		return out, err
	}
	if out.VideoURL != "" && s.cache != nil {
		if ref, err := s.cache.CacheURLWithProxy(ctx, out.VideoURL, accountProxyURL); err == nil && ref.URL != "" {
			out.VideoURL = ref.URL
		}
	}
	return out, nil
}

func (s *StudioService) GetVideoStatus(ctx context.Context, jobID string) (VideoJobStatus, error) {
	var out VideoJobStatus
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetVideoStatus(ctx, *account, jobID)
		return err
	})
	return out, err
}

func (s *StudioService) GetMusicVideoStatus(ctx context.Context, id string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetMusicVideoStatus(ctx, *account, id)
		return err
	})
	return out, err
}

func (s *StudioService) GetSocialVideoQuota(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetSocialVideoQuota(ctx, *account)
		return err
	})
	return out, err
}

// GetUpstreamModelsCached fetches GET /__api/models with a lock-free 5-minute TTL cache.
func (s *StudioService) GetUpstreamModelsCached(ctx context.Context, forceRefresh bool) ([]UpstreamModelInfo, error) {
	if !forceRefresh {
		if cached := s.upstreamModelsCache.Load(); cached != nil && time.Now().UnixNano() < cached.expiresAt {
			return cached.models, nil
		}
	}
	v, err, _ := s.upstreamModelsSF.Do("upstream_models", func() (any, error) {
		var models []UpstreamModelInfo
		err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
			var err error
			models, err = s.client.GetUpstreamModels(ctx, *account)
			return err
		})
		if err != nil {
			return nil, err
		}
		s.upstreamModelsCache.Store(&cachedUpstreamModels{
			models:    models,
			expiresAt: time.Now().Add(5 * time.Minute).UnixNano(),
		})
		return models, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]UpstreamModelInfo), nil
}

func (s *StudioService) ListAccountClips(ctx context.Context, limit, offset int, filter string) ([]ClipResult, error) {
	var out []ClipResult
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetAuthUserClips(ctx, *account, limit, offset, filter)
		return err
	})
	return out, err
}

func (s *StudioService) GetClipByID(ctx context.Context, clipID string) (*ClipResult, error) {
	var out *ClipResult
	err := s.withReadAccount(ctx, clipID, func(account *domain.Account) error {
		clips, err := s.client.GetClips(ctx, *account, []string{strings.TrimSpace(clipID)})
		if err != nil {
			return err
		}
		if len(clips) == 0 {
			return store.ErrNotFound
		}
		c := clips[0]
		out = &c
		return nil
	})
	return out, err
}

// GetClipLyricsTimestamps fetches per-line/word lyric timings via direct tool call
// songs__get_lyrics_timestamps.
func (s *StudioService) GetClipLyricsTimestamps(ctx context.Context, clipID string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, clipID, func(account *domain.Account) error {
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "songs__get_lyrics_timestamps", map[string]any{
			"clip_id": strings.TrimSpace(clipID),
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		out = res.ReturnContent
		if out == nil {
			out = map[string]any{"clip_id": clipID}
		}
		return nil
	})
	return out, err
}

// TrimClip performs a 0-credit DSP trim via audio__apply_effect ([Input, Trim, Output]).
func (s *StudioService) TrimClip(ctx context.Context, clipID string, startS, endS float64, title string, onProgress ProgressFunc) (GenerationOutput, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	if startS < 0 {
		return GenerationOutput{}, fmt.Errorf("%w: start_s must be >= 0", ErrInvalidInput)
	}
	if endS <= startS {
		return GenerationOutput{}, fmt.Errorf("%w: end_s (%.2f) must be > start_s (%.2f)", ErrInvalidInput, endS, startS)
	}
	graph := []map[string]any{
		{"node_type": "Input", "node_id": "input", "track_id": clipID},
		{"node_type": "Trim", "node_id": "trim", "input_ids": []string{"input"}, "start_s": startS, "end_s": endS},
		{"node_type": "Output", "input_ids": []string{"trim"}},
	}
	if strings.TrimSpace(title) == "" {
		title = fmt.Sprintf("Trim %.1fs-%.1fs", startS, endS)
	}
	return s.applyAudioEffect(ctx, clipID, graph, title, onProgress)
}

// TempoShiftClip performs a 0-credit DSP tempo and/or pitch shift via audio__apply_effect ([Input, TempoShift, Output]).
func (s *StudioService) TempoShiftClip(ctx context.Context, clipID string, speed, semitones float64, title string, onProgress ProgressFunc) (GenerationOutput, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return GenerationOutput{}, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	if speed == 0 {
		speed = 1.0
	}
	if speed < 0.25 || speed > 4.0 {
		return GenerationOutput{}, fmt.Errorf("%w: speed must be between 0.25 and 4.0", ErrInvalidInput)
	}
	if semitones < -12 || semitones > 12 {
		return GenerationOutput{}, fmt.Errorf("%w: semitones must be between -12 and 12", ErrInvalidInput)
	}
	if speed == 1.0 && semitones == 0 {
		return GenerationOutput{}, fmt.Errorf("%w: speed != 1.0 or semitones != 0 is required", ErrInvalidInput)
	}
	graph := []map[string]any{
		{"node_type": "Input", "node_id": "input", "track_id": clipID},
		{"node_type": "TempoShift", "node_id": "fx", "input_ids": []string{"input"}, "speed": speed, "semitones": semitones},
		{"node_type": "Output", "input_ids": []string{"fx"}},
	}
	if strings.TrimSpace(title) == "" {
		title = fmt.Sprintf("Tempo x%.2f %+.0fst", speed, semitones)
	}
	return s.applyAudioEffect(ctx, clipID, graph, title, onProgress)
}

func (s *StudioService) applyAudioEffect(ctx context.Context, sourceClipID string, graph []map[string]any, outputTitle string, onProgress ProgressFunc) (GenerationOutput, error) {
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.generation.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "DSP 音频处理任务已启动 (audio__apply_effect)", 0)

	var output GenerationOutput
	var rawClips []ClipResult
	var accountProxyURL string
	err := s.withPreferredAccount(ctx, sourceClipID, runtime.Timeout, false, func(account *domain.Account, release func()) error {
		output = GenerationOutput{AccountID: account.ID}
		accountProxyURL = account.ProxyURL
		args := map[string]any{
			"graph":        graph,
			"output_title": strings.TrimSpace(outputTitle),
		}
		convID, jobID, err := s.client.SendToolCall(ctx, *account, "", "audio__apply_effect", args, "lyria-4", false)
		if err != nil {
			return err
		}
		output.ConversationID = convID
		output.JobID = jobID
		emit("processing", "执行无损 DSP 效果器...", 30)
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, func(ev ConversationStreamEvent) {
			for _, m := range ev.ProgressMessages() {
				emit("upstream_stream", m, 50)
			}
		})
		if err != nil {
			return err
		}
		if res.ConversationID != "" {
			output.ConversationID = res.ConversationID
		}
		output.RawEvents = res.RawEvents
		output.OperationIDs = res.OperationIDs
		// Exclude the source clip ID if echoed in tool-call args.
		for _, cid := range res.ClipIDs {
			if cid != "" && cid != sourceClipID {
				output.ClipIDs = appendUnique(output.ClipIDs, cid)
			}
		}
		if len(output.ClipIDs) == 0 && len(output.OperationIDs) > 0 {
			emit("polling", "等待 DSP 效果处理完成...", 60)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, output.OperationIDs, time.Now().Add(runtime.PollTimeout), func(st ClipPollStatus) {
				emit("polling", st.ProgressMessage(), 65)
			})
			if err != nil {
				return err
			}
			output.ClipIDs = clipIDs
		}
		if len(output.ClipIDs) == 0 {
			if detail := res.FailureDetail(); detail != "" {
				return fmt.Errorf("audio__apply_effect completed without result_clip_id (%s)", detail)
			}
			return fmt.Errorf("audio__apply_effect completed without result_clip_id")
		}
		if s.db != nil {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		emit("clips_loading", "获取处理后的音频素材...", 75)
		clips, err := s.client.WaitForClipsReady(ctx, *account, output.ClipIDs, time.Now().Add(runtime.PollTimeout), func(stage, msg string) {
			emit(stage, msg, 80)
		})
		if err != nil {
			return err
		}
		release()
		rawClips = clips
		return nil
	})
	if err != nil {
		return output, err
	}
	builtClips, err := s.generation.buildClipOutputsParallel(ctx, rawClips, accountProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	output.Clips = builtClips
	emit("completed", "DSP 音频处理完成", 100)
	return output, nil
}

// CaptionClip runs audio__caption against a clip's audio URL.
func (s *StudioService) CaptionClip(ctx context.Context, clipID, prompt string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(prompt) == "" {
		prompt = "Describe the musical style, instruments, vocals, and overall mood of this track."
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, clipID, 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		clips, err := s.client.GetClips(ctx, *account, []string{clipID})
		if err != nil {
			return err
		}
		if len(clips) == 0 || strings.TrimSpace(clips[0].AudioURL) == "" {
			return store.ErrNotFound
		}
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "audio__caption", map[string]any{
			"prompt":    strings.TrimSpace(prompt),
			"audio_url": clips[0].AudioURL,
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		out = res.ReturnContent
		if out == nil {
			out = map[string]any{"clip_id": clipID, "raw_events": res.RawEvents}
		}
		return nil
	})
	return out, err
}

// TranscribeClip runs audio__transcribe against a clip's audio URL.
func (s *StudioService) TranscribeClip(ctx context.Context, clipID string) (map[string]any, error) {
	clipID = strings.TrimSpace(clipID)
	if clipID == "" {
		return nil, fmt.Errorf("%w: clip_id is required", ErrInvalidInput)
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, clipID, 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		clips, err := s.client.GetClips(ctx, *account, []string{clipID})
		if err != nil {
			return err
		}
		if len(clips) == 0 || strings.TrimSpace(clips[0].AudioURL) == "" {
			return store.ErrNotFound
		}
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "audio__transcribe", map[string]any{
			"audio_url": clips[0].AudioURL,
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		out = res.ReturnContent
		if out == nil {
			out = map[string]any{"clip_id": clipID, "lyrics": res.Lyrics, "raw_events": res.RawEvents}
		}
		return nil
	})
	return out, err
}

// GenerateLyrics generates standalone song lyrics via lyrics__create.
func (s *StudioService) GenerateLyrics(ctx context.Context, prompt string) (map[string]any, error) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return nil, fmt.Errorf("%w: prompt is required", ErrInvalidInput)
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		_, jobID, err := s.client.SendToolCall(ctx, *account, "", "lyrics__create", map[string]any{
			"prompt": prompt,
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		res, err := s.client.StreamToolCallResult(ctx, *account, jobID, nil)
		if err != nil {
			return err
		}
		out = res.ReturnContent
		if out == nil {
			out = map[string]any{"lyrics": res.Lyrics, "lyrics_id": res.LyricsID, "raw_events": res.RawEvents}
		}
		return nil
	})
	return out, err
}

// EditLyrics registers existing lyrics and rewrites them via lyrics__register -> lyrics__edit.
func (s *StudioService) EditLyrics(ctx context.Context, lyrics, prompt string) (map[string]any, error) {
	lyrics = strings.TrimSpace(lyrics)
	prompt = strings.TrimSpace(prompt)
	if lyrics == "" {
		return nil, fmt.Errorf("%w: lyrics is required", ErrInvalidInput)
	}
	if prompt == "" {
		return nil, fmt.Errorf("%w: prompt is required", ErrInvalidInput)
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, "", 2*time.Minute, false, func(account *domain.Account, _ func()) error {
		convID, regJobID, err := s.client.SendToolCall(ctx, *account, "", "lyrics__register", map[string]any{
			"lyrics": lyrics,
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		regRes, err := s.client.StreamToolCallResult(ctx, *account, regJobID, nil)
		if err != nil {
			return err
		}
		if regRes.ConversationID != "" {
			convID = regRes.ConversationID
		}
		if regRes.LyricsID == "" {
			if detail := regRes.FailureDetail(); detail != "" {
				return fmt.Errorf("lyrics__register did not return lyrics_id (%s)", detail)
			}
			return fmt.Errorf("lyrics__register did not return lyrics_id")
		}
		_, editJobID, err := s.client.SendToolCall(ctx, *account, convID, "lyrics__edit", map[string]any{
			"prompt":    prompt,
			"lyrics_id": regRes.LyricsID,
		}, "lyria-4", false)
		if err != nil {
			return err
		}
		editRes, err := s.client.StreamToolCallResult(ctx, *account, editJobID, nil)
		if err != nil {
			return err
		}
		out = editRes.ReturnContent
		if out == nil {
			out = map[string]any{"lyrics": editRes.Lyrics, "lyrics_id": firstNonEmpty(editRes.LyricsID, regRes.LyricsID), "raw_events": editRes.RawEvents}
		}
		return nil
	})
	return out, err
}

func (s *StudioService) UpdateClip(ctx context.Context, clipID, title, privacy string) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, clipID, time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateClip(ctx, *account, clipID, title, privacy)
		return err
	})
	return out, err
}

func (s *StudioService) DeleteClips(ctx context.Context, clipIDs []string) (map[string]any, error) {
	var preferredClipID string
	if len(clipIDs) > 0 {
		preferredClipID = clipIDs[0]
	}
	var out map[string]any
	err := s.withPreferredAccount(ctx, preferredClipID, time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.DeleteClips(ctx, *account, clipIDs)
		return err
	})
	return out, err
}

func (s *StudioService) SetClipFavorite(ctx context.Context, clipID string, isFavorite bool) (map[string]any, error) {
	var out map[string]any
	err := s.withPreferredAccount(ctx, clipID, time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.SetClipFavorite(ctx, *account, clipID, isFavorite)
		return err
	})
	return out, err
}

func (s *StudioService) ListFavoriteClips(ctx context.Context, limit int) ([]ClipResult, error) {
	var out []ClipResult
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetFavoriteClips(ctx, *account, limit)
		return err
	})
	return out, err
}

func (s *StudioService) GetClipLineage(ctx context.Context, clipID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, clipID, func(account *domain.Account) error {
		var err error
		out, err = s.client.GetClipLineage(ctx, *account, clipID)
		return err
	})
	return out, err
}

func (s *StudioService) GetClipVersions(ctx context.Context, clipID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, clipID, func(account *domain.Account) error {
		var err error
		out, err = s.client.GetClipVersions(ctx, *account, clipID)
		return err
	})
	return out, err
}

func (s *StudioService) SearchLibrary(ctx context.Context, kind, query string, limit int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.SearchLibrary(ctx, *account, kind, query, limit)
		return err
	})
	return out, err
}

func (s *StudioService) ListConversations(ctx context.Context, limit, offset int) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.ListConversations(ctx, *account, limit, offset)
		return err
	})
	return out, err
}

func (s *StudioService) GetConversation(ctx context.Context, conversationID string) (any, error) {
	var out any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetConversation(ctx, *account, conversationID)
		return err
	})
	return out, err
}

func (s *StudioService) DeleteConversation(ctx context.Context, conversationID string) (any, error) {
	var out any
	err := s.withPreferredAccount(ctx, "", time.Minute, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.DeleteConversation(ctx, *account, conversationID)
		return err
	})
	return out, err
}

func (s *StudioService) GetConversationRunningJob(ctx context.Context, conversationID string) (map[string]any, error) {
	var out map[string]any
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetConversationRunningJob(ctx, *account, conversationID)
		return err
	})
	return out, err
}

func (s *StudioService) GetAccountSettings(ctx context.Context) (UserSafetySettings, error) {
	var out UserSafetySettings
	err := s.withReadAccount(ctx, "", func(account *domain.Account) error {
		var err error
		out, err = s.client.GetUserSafetySettings(ctx, *account)
		return err
	})
	return out, err
}

func (s *StudioService) UpdateAccountSettings(ctx context.Context, settings UserSafetySettings) (UserSafetySettings, error) {
	var out UserSafetySettings
	err := s.withPreferredAccount(ctx, "", 30*time.Second, false, func(account *domain.Account, _ func()) error {
		var err error
		out, err = s.client.UpdateUserSafetySettings(ctx, *account, settings)
		return err
	})
	return out, err
}

func (s *StudioService) RefreshAccountSubscription(ctx context.Context, accountID int64) (map[string]any, error) {
	account, err := s.db.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	s.accounts.applyDefaultProxy(ctx, account)
	account, err = s.accounts.ensureFreshBearerForManualRequest(ctx, account)
	if err != nil {
		return nil, err
	}
	res, err := s.client.RefreshBillingSubscription(ctx, *account)
	if err != nil {
		return nil, err
	}
	_, _ = s.accounts.RefreshCredits(ctx, accountID)
	return res, nil
}

func (s *StudioService) GetAccountBillingSummary(ctx context.Context, accountID int64) (map[string]any, error) {
	account, err := s.db.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	s.accounts.applyDefaultProxy(ctx, account)
	account, err = s.accounts.ensureFreshBearerForManualRequest(ctx, account)
	if err != nil {
		return nil, err
	}
	return s.client.GetBillingSummary(ctx, *account)
}

// AcquireRealtimeAccount leases an active account for a WebSocket realtime session.
func (s *StudioService) AcquireRealtimeAccount(ctx context.Context) (*domain.Account, func(), error) {
	return s.accounts.AcquireLeaseExcluding(ctx, nil, 30*time.Minute)
}

// Client exposes the underlying FlowMusicClient for WebSocket dialing.
func (s *StudioService) Client() *FlowMusicClient {
	return s.client
}

// UploadAudioLimitBytes caps audio upload body size (60 MB, matching Lyria 4 upstream limit).
const UploadAudioLimitBytes = 60 << 20

// ReadUploadBytes reads at most UploadAudioLimitBytes from r.
func ReadUploadBytes(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, UploadAudioLimitBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > UploadAudioLimitBytes {
		return nil, fmt.Errorf("audio file exceeds 60MB upload limit")
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("audio file is empty")
	}
	return data, nil
}
