package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
	"flowmusic2api/internal/storage"
	"flowmusic2api/internal/store"
)

type GenerationService struct {
	cfg      config.Config
	db       *store.Store
	accounts *AccountService
	client   *FlowMusicClient
	cache    *storage.Cache
}

type GenerationOutput struct {
	AccountID      int64        `json:"account_id"`
	ConversationID string       `json:"conversation_id,omitempty"`
	JobID          string       `json:"job_id"`
	OperationIDs   []string     `json:"operation_ids,omitempty"`
	ClipIDs        []string     `json:"clip_ids"`
	Clips          []ClipOutput `json:"clips"`
	RawEvents      []string     `json:"-"`
	GeneratedRaw   string       `json:"generated_raw,omitempty"`
}

type ClipOutput struct {
	ID              string           `json:"id"`
	Title           string           `json:"title"`
	Audio           domain.MediaRef  `json:"audio"`
	Wav             *domain.MediaRef `json:"wav,omitempty"`
	Image           *domain.MediaRef `json:"image,omitempty"`
	Video           *domain.MediaRef `json:"video,omitempty"`
	Lyrics          string           `json:"lyrics,omitempty"`
	LyricsID        string           `json:"lyrics_id,omitempty"`
	SoundPrompt     string           `json:"sound_prompt,omitempty"`
	OperationID     string           `json:"operation_id,omitempty"`
	OperationType   string           `json:"operation_type,omitempty"`
	DurationSeconds float64          `json:"duration_seconds,omitempty"`
	CreatedAt       string           `json:"created_at,omitempty"`
}

type GenerationProgress struct {
	Stage    string
	Message  string
	Progress int
}

type ProgressFunc func(GenerationProgress)

type GenerationResultLookup struct {
	AccountID    int64
	JobID        string
	OperationIDs []string
	ClipIDs      []string
}

func NewGenerationService(cfg config.Config, db *store.Store, accounts *AccountService, client *FlowMusicClient, cache *storage.Cache) *GenerationService {
	return &GenerationService{cfg: cfg, db: db, accounts: accounts, client: client, cache: cache}
}

// Cache returns the configured media cache instance.
func (s *GenerationService) Cache() *storage.Cache {
	return s.cache
}

func (s *GenerationService) Generate(ctx context.Context, prompt, model string) (GenerationOutput, error) {
	return s.GenerateWithProgress(ctx, prompt, model, nil)
}

func (s *GenerationService) GenerateWithProgress(ctx context.Context, prompt, model string, onProgress ProgressFunc) (GenerationOutput, error) {
	var output GenerationOutput
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	emit("started", "音乐生成任务已启动", 0)
	excludedAccounts := map[int64]struct{}{}
	refreshedOnce := map[int64]bool{}
	var preferredAccountID int64
	var lastFallbackErr error
	for {
		output = GenerationOutput{}
		emit("account_selecting", "选择可用 FlowMusic 账号...", 3)
		account, releaseAccount, err := s.accounts.AcquirePreferredLease(ctx, preferredAccountID, excludedAccounts, runtime.Timeout, true)
		preferredAccountID = 0
		if err != nil {
			if lastFallbackErr != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				return output, fmt.Errorf("no fallback FlowMusic account after upstream failure: %w", lastFallbackErr)
			}
			return output, err
		}
		var releaseOnce sync.Once
		safeRelease := func() { releaseOnce.Do(releaseAccount) }
		defer safeRelease()
		output.AccountID = account.ID
		start := time.Now()
		reqPayload, _ := json.Marshal(map[string]any{"prompt": prompt, "model": model})
		logID, _ := s.db.CreateRequestLog(ctx, domain.RequestLog{
			AccountID:   &account.ID,
			Operation:   "music.generate",
			RequestBody: string(reqPayload),
			StatusCode:  102,
			StatusText:  "running",
			Progress:    1,
		})

		var activeConversationID string
		var convIDMu sync.Mutex
		setConversationID := func(id string) {
			id = strings.TrimSpace(id)
			if id == "" {
				return
			}
			convIDMu.Lock()
			activeConversationID = id
			convIDMu.Unlock()
		}
		stopUpstreamIfCanceled := func() {
			convIDMu.Lock()
			cid := activeConversationID
			convIDMu.Unlock()
			if cid == "" {
				return
			}
			accCopy := *account
			go func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = s.client.StopConversation(stopCtx, accCopy, cid, false)
			}()
		}

		shouldFallback := func(err error) bool {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				stopUpstreamIfCanceled()
				emit("request_stopped", fmt.Sprintf("生成请求已结束: %s", err.Error()), 100)
				s.failLog(ctx, logID, account.ID, reqPayload, start, err)
				_ = s.db.TouchAccountUsed(context.Background(), account.ID)
				return false
			}
			if isInsufficientCreditsFailure(err) {
				s.accounts.MarkAccountOutOfCredits(ctx, account.ID)
				emit("account_credits_exhausted", fmt.Sprintf("账号 %d 积分不足 (HTTP 402)，立即切换下一个可用账号...", account.ID), 5)
				s.failLog(ctx, logID, account.ID, reqPayload, start, err)
				lastFallbackErr = err
				excludedAccounts[account.ID] = struct{}{}
				safeRelease()
				return true
			}
			if retryAfter, ok := isRateLimitFailure(err); ok {
				s.accounts.MarkAccountCooldown(account.ID, retryAfter)
				emit("account_cooldown", fmt.Sprintf("账号 %d 触发上游限流，冷却 %s 并切换账号...", account.ID, retryAfter.Round(time.Second)), 5)
				lastFallbackErr = err
				excludedAccounts[account.ID] = struct{}{}
				safeRelease()
				return true
			}
			// HTTP 401: try a single refresh and retry on the SAME account before failing over.
			if isUnauthorizedFailure(err) {
				if !refreshedOnce[account.ID] && canRefreshAccount(*account) {
					refreshedOnce[account.ID] = true
					emit("account_refresh", fmt.Sprintf("账号 %d 凭证过期 (401)，刷新令牌后同账号重试...", account.ID), 5)
					refreshed, refreshErr := s.accounts.RefreshAccountForUnauthorized(ctx, account.ID, firstNonEmpty(account.AT, account.FlowBearer))
					if refreshErr == nil && refreshed != nil && hasCurrentFlowBearer(*refreshed, time.Now().UTC()) {
						preferredAccountID = account.ID
						safeRelease()
						return true
					}
					if refreshErr != nil {
						err = fmt.Errorf("unauthorized (%w); refresh failed: %v", err, refreshErr)
					}
				}
				emit("account_failed", fmt.Sprintf("账号 %d 认证失败: %s", account.ID, err.Error()), 0)
				s.failLog(ctx, logID, account.ID, reqPayload, start, err)
				s.recordFailureWithOptions(ctx, account.ID, true, true)
				emit("account_fallback", "认证失败，切换下一个账号重试...", 5)
				lastFallbackErr = err
				excludedAccounts[account.ID] = struct{}{}
				safeRelease()
				return true
			}
			// HTTP 403 (Cloudflare / ownership / WAF): never treat as expired JWT and never ban.
			if isForbiddenFailure(err) {
				s.accounts.MarkAccountCooldown(account.ID, 30*time.Second)
				emit("account_forbidden", fmt.Sprintf("账号 %d 收到 403 拒绝，不刷新令牌、不禁用账号，切换下一个账号...", account.ID), 5)
				s.failLog(ctx, logID, account.ID, reqPayload, start, err)
				lastFallbackErr = err
				excludedAccounts[account.ID] = struct{}{}
				safeRelease()
				return true
			}
			emit("account_failed", fmt.Sprintf("账号 %d 生成失败: %s", account.ID, err.Error()), 0)
			s.failLog(ctx, logID, account.ID, reqPayload, start, err)
			// Never permanently ban healthy accounts on transient 408/5xx upstream failures.
			allowBan := !isTransientUpstreamFailure(err)
			s.recordFailureWithOptions(ctx, account.ID, true, allowBan)
			return false
		}

		emit("conversation_starting", "提交 FlowMusic 音乐生成请求...", 10)
		convResult, err := retryValueUnless(ctx, runtime.MaxAttempts, isNonRetryableAccountFailure, func() (ConversationResult, error) {
			return s.client.StartConversation(ctx, *account, prompt, model)
		})
		if err != nil {
			if shouldFallback(err) {
				continue
			}
			return output, err
		}
		output.JobID = convResult.JobID
		setConversationID(convResult.JobID)
		output.OperationIDs = append(output.OperationIDs, convResult.OperationIDs...)
		output.ClipIDs = append(output.ClipIDs, convResult.ClipIDs...)
		emit("conversation_started", fmt.Sprintf("FlowMusic 任务已创建: %s", convResult.JobID), 25)
		_ = s.db.UpdateRequestLogProgress(ctx, logID, "streaming", 30)

		emit("streaming", "等待上游流式工具调用...", 30)
		stream, err := retryValueUnless(ctx, runtime.MaxAttempts, isNonRetryableAccountFailure, func() (ConversationResult, error) {
			return s.client.StreamMessagesWithEvents(ctx, *account, convResult.JobID, func(event ConversationStreamEvent) {
				if event.Event == "conversation_id" {
					var cidPayload map[string]any
					if json.Unmarshal([]byte(event.Data), &cidPayload) == nil {
						setConversationID(findString(cidPayload, "id"))
					}
				}
				for _, message := range event.ProgressMessages() {
					emit("upstream_stream", message, 35)
				}
			})
		})
		if err != nil {
			if shouldFallback(err) {
				continue
			}
			return output, err
		}
		output.RawEvents = stream.RawEvents
		output.OperationIDs = append(output.OperationIDs, stream.OperationIDs...)
		output.ClipIDs = append(output.ClipIDs, stream.ClipIDs...)
		_ = s.db.UpdateRequestLogProgress(ctx, logID, "generating", 50)
		if len(output.ClipIDs) == 0 {
			pollIDs := uniqueStrings(append(convResult.OperationIDs, stream.OperationIDs...))
			if len(pollIDs) == 0 {
				hasToolCall, _ := streamAudioDiagnostics(stream)
				if hasToolCall {
					lyricsIDs := extractToolLyricsIDs(stream.RawEvents)
					if len(lyricsIDs) > 0 {
						emit("polling", "有工具调用，用 lyrics_id 轮询上游生成结果...", 50)
						deadline := time.Now().Add(runtime.PollTimeout)
						clipIDs, pollErr := s.client.PollClipsWithProgress(ctx, *account, lyricsIDs, deadline, func(status ClipPollStatus) {
							emit("polling", status.ProgressMessage(), 55)
						})
						if pollErr == nil && len(clipIDs) > 0 {
							output.ClipIDs = clipIDs
						}
					}
				}
				if len(output.ClipIDs) == 0 {
					convIDMu.Lock()
					cid := activeConversationID
					convIDMu.Unlock()
					err := noAudioToolCallError(stream, firstNonEmpty(cid, output.ConversationID), firstNonEmpty(stream.JobID, output.JobID))
					emit("upstream_no_tool", err.Error(), 55)
					s.failLog(ctx, logID, account.ID, reqPayload, start, err)
					return output, err
				}
			} else {
				emit("polling", "按 operation_id 轮询歌曲生成状态...", 50)
				deadline := time.Now().Add(runtime.PollTimeout)
				clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, pollIDs, deadline, func(status ClipPollStatus) {
					emit("polling", status.ProgressMessage(), 55)
				})
				if err != nil {
					if shouldFallback(err) {
						continue
					}
					return output, err
				}
				output.ClipIDs = clipIDs
			}
		}
		if len(output.ClipIDs) > 0 {
			_ = s.db.RecordClipOwners(context.WithoutCancel(ctx), output.ClipIDs, account.ID)
		}
		_ = s.db.UpdateRequestLogProgress(ctx, logID, "processing", 70)
		emit("clips_loading", "获取歌曲素材信息...", 70)
		clips, err := retryValueUnless(ctx, runtime.MaxAttempts, isNonRetryableAccountFailure, func() ([]ClipResult, error) {
			return s.client.GetClips(ctx, *account, output.ClipIDs)
		})
		if err != nil {
			if shouldFallback(err) {
				continue
			}
			return output, err
		}
		// Upstream FlowMusic API calls are complete; release the account slot early
		// before potentially slow media downloads and local/S3/R2 caching.
		safeRelease()
		if len(clips) == 0 {
			err := fmt.Errorf("flowmusic returned no clips")
			s.failLog(ctx, logID, account.ID, reqPayload, start, err)
			s.recordFailure(ctx, account.ID)
			return output, err
		}
		builtClips, err := s.buildClipOutputsParallel(ctx, clips, account.ProxyURL, runtime.MaxAttempts, emit)
		if err != nil {
			s.failLog(ctx, logID, account.ID, reqPayload, start, err)
			s.recordFailure(ctx, account.ID)
			return output, err
		}
		if len(builtClips) == 0 {
			err := fmt.Errorf("flowmusic returned clips without audio")
			s.failLog(ctx, logID, account.ID, reqPayload, start, err)
			s.recordFailure(ctx, account.ID)
			return output, err
		}
		output.Clips = builtClips
		respPayload, _ := json.Marshal(output)
		_ = s.db.UpdateRequestLog(ctx, logID, domain.RequestLog{
			AccountID:       &account.ID,
			RequestBody:     string(reqPayload),
			ResponseBody:    string(respPayload),
			ResponseExcerpt: truncate(string(respPayload), 2048),
			StatusCode:      200,
			DurationMS:      time.Since(start).Milliseconds(),
			StatusText:      "success",
			Progress:        100,
		})
		_ = s.db.RecordAccountGenerationResult(context.Background(), account.ID, "music", true)
		emit("completed", "音乐生成完成，准备返回结果", 100)
		return output, nil
	}
}

func (s *GenerationService) LookupResult(ctx context.Context, lookup GenerationResultLookup, onProgress ProgressFunc) (GenerationOutput, error) {
	var output GenerationOutput
	var emitMu sync.Mutex
	emit := func(stage, message string, progress int) {
		if onProgress == nil || strings.TrimSpace(message) == "" {
			return
		}
		emitMu.Lock()
		onProgress(GenerationProgress{Stage: stage, Message: message, Progress: progress})
		emitMu.Unlock()
	}
	runtime := s.effectiveGenerationRuntimeConfig(ctx)
	if runtime.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, runtime.Timeout)
		defer cancel()
	}
	lookup.JobID = strings.TrimSpace(lookup.JobID)
	lookup.OperationIDs = uniqueStrings(lookup.OperationIDs)
	lookup.ClipIDs = uniqueStrings(lookup.ClipIDs)
	if lookup.JobID == "" && len(lookup.OperationIDs) == 0 && len(lookup.ClipIDs) == 0 {
		return output, fmt.Errorf("job_id, operation_ids, or clip_ids is required")
	}

	preferredID := lookup.AccountID
	if preferredID <= 0 && len(lookup.ClipIDs) > 0 {
		if ownerID, ok, ownerErr := s.db.GetClipOwner(ctx, lookup.ClipIDs[0]); ownerErr == nil && ok && ownerID > 0 {
			preferredID = ownerID
		}
	}
	account, release, err := s.lookupAccount(ctx, preferredID, runtime.Timeout)
	if err != nil {
		return output, err
	}
	defer release()
	output.AccountID = account.ID
	output.JobID = lookup.JobID
	output.OperationIDs = append(output.OperationIDs, lookup.OperationIDs...)
	output.ClipIDs = append(output.ClipIDs, lookup.ClipIDs...)

	if len(output.ClipIDs) == 0 {
		pollIDs := append([]string{}, lookup.OperationIDs...)
		if lookup.JobID != "" {
			emit("streaming", "读取 FlowMusic 历史流式结果...", 20)
			stream, err := s.client.StreamMessagesWithEvents(ctx, *account, lookup.JobID, func(event ConversationStreamEvent) {
				for _, message := range event.ProgressMessages() {
					emit("upstream_stream", message, 35)
				}
			})
			if err != nil {
				return output, err
			}
			output.RawEvents = stream.RawEvents
			output.OperationIDs = uniqueStrings(append(output.OperationIDs, stream.OperationIDs...))
			output.ClipIDs = uniqueStrings(append(output.ClipIDs, stream.ClipIDs...))
			pollIDs = uniqueStrings(append(pollIDs, stream.OperationIDs...))
		}
		if len(output.ClipIDs) == 0 {
			if len(pollIDs) == 0 {
				return output, noAudioToolCallError(ConversationResult{JobID: lookup.JobID, RawEvents: output.RawEvents}, output.ConversationID, lookup.JobID)
			}
			emit("polling", "开始后查 FlowMusic 生成结果...", 30)
			clipIDs, err := s.client.PollClipsWithProgress(ctx, *account, pollIDs, time.Now().Add(runtime.PollTimeout), func(status ClipPollStatus) {
				emit("polling", status.ProgressMessage(), 50)
			})
			if err != nil {
				return output, err
			}
			output.ClipIDs = clipIDs
		}
	}
	if len(output.ClipIDs) == 0 {
		return output, fmt.Errorf("flowmusic lookup returned no clip ids")
	}

	emit("clips_loading", "获取歌曲素材信息...", 70)
	clips, err := retryValueUnless(ctx, runtime.MaxAttempts, isAuthFailure, func() ([]ClipResult, error) {
		return s.client.GetClips(ctx, *account, output.ClipIDs)
	})
	if err != nil {
		return output, err
	}
	release()
	if len(clips) == 0 {
		return output, fmt.Errorf("flowmusic returned no clips")
	}
	builtClips, err := s.buildClipOutputsParallel(ctx, clips, account.ProxyURL, runtime.MaxAttempts, emit)
	if err != nil {
		return output, err
	}
	if len(builtClips) == 0 {
		return output, fmt.Errorf("flowmusic returned clips without audio")
	}
	output.Clips = builtClips
	emit("completed", "后查结果完成", 100)
	return output, nil
}

func (s *GenerationService) buildClipOutputsParallel(ctx context.Context, clips []ClipResult, proxyURL string, attempts int, emit progressEmitter) ([]ClipOutput, error) {
	if len(clips) == 0 {
		return nil, nil
	}
	if len(clips) == 1 {
		item, ok, err := s.buildClipOutput(ctx, clips[0], proxyURL, attempts, emit)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		return []ClipOutput{item}, nil
	}
	type clipBuildResult struct {
		item ClipOutput
		ok   bool
		err  error
	}
	results := make([]clipBuildResult, len(clips))
	var wg sync.WaitGroup
	for i, clip := range clips {
		wg.Add(1)
		go func(idx int, c ClipResult) {
			defer wg.Done()
			item, ok, err := s.buildClipOutput(ctx, c, proxyURL, attempts, emit)
			results[idx] = clipBuildResult{item: item, ok: ok, err: err}
		}(i, clip)
	}
	wg.Wait()
	out := make([]ClipOutput, 0, len(clips))
	for _, res := range results {
		if res.err != nil {
			return nil, res.err
		}
		if res.ok {
			out = append(out, res.item)
		}
	}
	return out, nil
}

func newClipOutput(clip ClipResult) ClipOutput {
	return ClipOutput{
		ID:              clip.ID,
		Title:           clip.Title,
		Lyrics:          clip.Lyrics,
		LyricsID:        clip.LyricsID,
		SoundPrompt:     clip.SoundPrompt,
		OperationID:     clip.OperationID,
		OperationType:   clip.OperationType,
		DurationSeconds: clip.DurationSeconds,
		CreatedAt:       clip.CreatedAt,
	}
}

type progressEmitter func(stage, message string, progress int)

// buildClipOutput caches media for one clip concurrently across audio/wav/image/video.
// Primary audio cache failures are hard errors; wav/image/video soft-fail to original URLs
// because FlowMusic often returns wav_url before the object is actually available (HTTP 404).
func (s *GenerationService) buildClipOutput(ctx context.Context, clip ClipResult, proxyURL string, attempts int, emit progressEmitter) (ClipOutput, bool, error) {
	if clip.AudioURL == "" && clip.WavURL == "" {
		return ClipOutput{}, false, nil
	}
	item := newClipOutput(clip)
	label := firstNonEmpty(clip.Title, clip.ID)

	var (
		wg       sync.WaitGroup
		audioRef domain.MediaRef
		audioErr error
		wavRef   *domain.MediaRef
		imgRef   *domain.MediaRef
		vidRef   *domain.MediaRef
	)
	if clip.AudioURL != "" {
		if emit != nil {
			emit("caching", fmt.Sprintf("缓存音频文件: %s", label), 82)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ref, err := s.cacheRequiredURL(ctx, attempts, clip.AudioURL, proxyURL)
			if err != nil {
				audioErr = fmt.Errorf("cache audio: %w", err)
				return
			}
			audioRef = ref
		}()
	}
	if clip.WavURL != "" {
		if emit != nil {
			emit("caching", fmt.Sprintf("缓存 WAV 文件: %s", label), 86)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ref, fallback, _ := s.cacheOptionalURL(ctx, attempts, clip.WavURL, proxyURL)
			wavRef = &ref
			if fallback && emit != nil {
				emit("caching", fmt.Sprintf("WAV 暂不可用，已回退原链接: %s", label), 86)
			}
		}()
	}
	if clip.ImageURL != "" {
		if emit != nil {
			emit("caching", fmt.Sprintf("缓存封面: %s", label), 90)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ref, fallback, _ := s.cacheOptionalURL(ctx, attempts, clip.ImageURL, proxyURL)
			imgRef = &ref
			if fallback && emit != nil {
				emit("caching", fmt.Sprintf("封面缓存失败，已回退原链接: %s", label), 90)
			}
		}()
	}
	if clip.VideoURL != "" {
		if emit != nil {
			emit("caching", fmt.Sprintf("缓存视频: %s", label), 92)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ref, fallback, _ := s.cacheOptionalURL(ctx, attempts, clip.VideoURL, proxyURL)
			vidRef = &ref
			if fallback && emit != nil {
				emit("caching", fmt.Sprintf("视频缓存失败，已回退原链接: %s", label), 92)
			}
		}()
	}
	wg.Wait()
	if audioErr != nil {
		return ClipOutput{}, false, audioErr
	}
	item.Audio = audioRef
	item.Wav = wavRef
	item.Image = imgRef
	item.Video = vidRef
	return item, true, nil
}

func originalMediaRef(sourceURL string) domain.MediaRef {
	sourceURL = strings.TrimSpace(sourceURL)
	return domain.MediaRef{OriginalURL: sourceURL, URL: sourceURL}
}

func (s *GenerationService) cacheRequiredURL(ctx context.Context, attempts int, sourceURL, proxyURL string) (domain.MediaRef, error) {
	return retryValue(ctx, attempts, func() (domain.MediaRef, error) {
		return s.cache.CacheURLWithProxy(ctx, sourceURL, proxyURL)
	})
}

// cacheOptionalURL caches when possible; on download/cache errors returns the original URL
// so optional assets (wav/image/video) never fail an otherwise successful generation.
func (s *GenerationService) cacheOptionalURL(ctx context.Context, attempts int, sourceURL, proxyURL string) (domain.MediaRef, bool, error) {
	sourceURL = strings.TrimSpace(sourceURL)
	if sourceURL == "" {
		return domain.MediaRef{}, false, nil
	}
	ref, err := retryValue(ctx, attempts, func() (domain.MediaRef, error) {
		return s.cache.CacheURLWithProxy(ctx, sourceURL, proxyURL)
	})
	if err != nil {
		return originalMediaRef(sourceURL), true, nil
	}
	return ref, false, nil
}

func (s *GenerationService) lookupAccount(ctx context.Context, accountID int64, leaseTTL time.Duration) (*domain.Account, func(), error) {
	if accountID > 0 {
		account, err := s.db.GetAccount(ctx, accountID)
		if err == nil && account != nil {
			s.accounts.applyDefaultProxy(ctx, account)
			account, err = s.accounts.ensureFreshBearerForManualRequest(ctx, account)
			if err == nil {
				return account, func() {}, nil
			}
		}
	}
	return s.accounts.AcquirePreferredLease(ctx, accountID, nil, leaseTTL, false)
}

func uniqueStrings(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = appendUnique(out, value)
	}
	return out
}

// TextOnlyReplyError is returned when the upstream Producer replies with text
// instead of invoking a music-generation tool. Audio-only endpoints still treat
// this as a generation failure, while chat endpoints can surface Text directly.
type TextOnlyReplyError struct {
	Text           string
	ConversationID string
	JobID          string
}

func (e *TextOnlyReplyError) Error() string {
	return "音乐生成失败：上游未调用音乐生成工具，请检查提示词是否包含音乐相关描述"
}

func noAudioToolCallError(stream ConversationResult, conversationID, jobID string) error {
	hasToolCall, text := streamAudioDiagnostics(stream)
	replyText := strings.TrimSpace(stream.TextReply)
	if replyText == "" && text != "" && text != "assistant_text_reply" {
		replyText = text
	}
	switch {
	case hasToolCall && (text != "" || replyText != ""):
		return fmt.Errorf("音乐生成失败：上游已调用生成工具但未返回任务 ID，请稍后重试")
	case hasToolCall:
		return fmt.Errorf("音乐生成失败：上游已调用生成工具但未返回任务 ID，请稍后重试")
	case replyText != "":
		return &TextOnlyReplyError{
			Text:           replyText,
			ConversationID: conversationID,
			JobID:          jobID,
		}
	case text != "":
		return fmt.Errorf("音乐生成失败：上游未调用音乐生成工具，请检查提示词是否包含音乐相关描述")
	default:
		return fmt.Errorf("音乐生成失败：上游未返回音乐生成结果，请检查账号状态后重试")
	}
}

func streamAudioDiagnostics(stream ConversationResult) (bool, string) {
	var hasToolCall bool
	var texts []string
	for _, raw := range stream.RawEvents {
		event := parseConversationStreamEvent("", raw)
		if isSongGenerationTool(event.ToolName) && (event.PartKind == "tool-call" || event.PartKind == "tool-return" || event.PartKind == "retry-prompt") {
			hasToolCall = true
		}
		switch event.PartKind {
		case "text":
			if text := firstNonEmpty(event.TextDelta, event.TextContent); text != "" {
				texts = append(texts, text)
			}
		case "retry-prompt":
			if event.TextContent != "" {
				texts = append(texts, event.TextContent)
			}
		}
	}
	summary := strings.TrimSpace(strings.Join(texts, ""))
	if summary == "" && stream.HasTextReply {
		summary = "assistant_text_reply"
	}
	return hasToolCall, summary
}

type generationRuntimeConfig struct {
	Timeout     time.Duration
	PollTimeout time.Duration
	MaxAttempts int
}

func (s *GenerationService) effectiveGenerationRuntimeConfig(ctx context.Context) generationRuntimeConfig {
	cfg := generationRuntimeConfig{
		Timeout:     s.cfg.GenerationTimeout,
		PollTimeout: s.cfg.GenerationTimeout,
		MaxAttempts: 1,
	}
	if dbCfg, err := s.db.GetGenerationConfigSnapshot(ctx); err == nil && dbCfg != nil {
		if dbCfg.Timeout > 0 {
			cfg.Timeout = time.Duration(dbCfg.Timeout) * time.Second
		}
		if dbCfg.VideoTimeout > 0 {
			cfg.PollTimeout = time.Duration(dbCfg.VideoTimeout) * time.Second
		}
		if dbCfg.MaxRetries > 0 {
			cfg.MaxAttempts = dbCfg.MaxRetries
		}
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = cfg.Timeout
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 1
	}
	return cfg
}

func retryValue[T any](ctx context.Context, attempts int, fn func() (T, error)) (T, error) {
	return retryValueUnless(ctx, attempts, nil, fn)
}

func retryValueUnless[T any](ctx context.Context, attempts int, stopRetry func(error) bool, fn func() (T, error)) (T, error) {
	var zero T
	if attempts <= 0 {
		attempts = 1
	}
	var lastErr error
	backoff := 500 * time.Millisecond
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		value, err := fn()
		if err == nil {
			return value, nil
		}
		lastErr = err
		if stopRetry != nil && stopRetry(err) {
			break
		}
		if i == attempts-1 {
			break
		}
		timer := time.NewTimer(backoff)
		backoff *= 2
		if backoff > 10*time.Second {
			backoff = 10 * time.Second
		}
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
	}
	return zero, lastErr
}

func isAuthRejectionErr(err error) bool {
	if err == nil {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return isAuthRejection(upstreamErr.StatusCode, upstreamErr.Body)
	}
	return false
}

func isUnauthorizedFailure(err error) bool {
	if err == nil {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return upstreamErr.StatusCode == http.StatusUnauthorized
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "http 401") || strings.Contains(text, "unauthorized")
}

func containsModerationMarker(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"flagged by moderation",
		"moderation",
		"cannot be used",
		"content_policy",
		"policy violation",
		"inappropriate",
		"unsafe content",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// IsModerationForbidden reports whether an upstream HTTP 403 is a FlowMusic
// content/text moderation rejection rather than an account/WAF/Cloudflare block.
// Such rejections must NOT put healthy accounts into a 30s cooldown or fail over.
func IsModerationForbidden(err error) bool {
	if err == nil {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if !errors.As(err, &upstreamErr) || upstreamErr.StatusCode != http.StatusForbidden {
		return false
	}
	body := strings.TrimSpace(upstreamErr.Body)
	if !strings.HasPrefix(body, "{") {
		return false
	}
	return containsModerationMarker(body)
}

// IsModerationError reports whether err represents a content/moderation rejection,
// either via an upstream HTTP 403 moderation payload or an SSE error frame.
func IsModerationError(err error) bool {
	if IsModerationForbidden(err) {
		return true
	}
	if serr, ok := IsUpstreamStreamError(err); ok && serr.IsModeration() {
		return true
	}
	return false
}

func isForbiddenFailure(err error) bool {
	if err == nil {
		return false
	}
	if IsModerationForbidden(err) {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return upstreamErr.StatusCode == http.StatusForbidden
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "http 403") || strings.Contains(text, "forbidden")
}

func isInsufficientCreditsFailure(err error) bool {
	if err == nil {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return upstreamErr.StatusCode == http.StatusPaymentRequired
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "http 402") || strings.Contains(text, "payment required") || strings.Contains(text, "insufficient credits")
}

func isTransientUpstreamFailure(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := IsUpstreamStreamError(err); ok {
		return true
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return upstreamErr.StatusCode == http.StatusRequestTimeout ||
			upstreamErr.StatusCode == http.StatusTooManyRequests ||
			(upstreamErr.StatusCode >= 500 && upstreamErr.StatusCode <= 599)
	}
	return false
}

func isAuthFailure(err error) bool {
	if err == nil {
		return false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) {
		return upstreamErr.StatusCode == http.StatusUnauthorized || upstreamErr.StatusCode == http.StatusForbidden
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "http 401") || strings.Contains(text, "http 403") || strings.Contains(text, "unauthorized") || strings.Contains(text, "forbidden")
}

func isRateLimitFailure(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	var upstreamErr *upstreamHTTPError
	if errors.As(err, &upstreamErr) && upstreamErr.StatusCode == http.StatusTooManyRequests {
		d := upstreamErr.RetryAfter
		if d <= 0 {
			d = 30 * time.Second
		}
		return d, true
	}
	return 0, false
}

func isAuthOrRateLimitFailure(err error) bool {
	if isAuthFailure(err) {
		return true
	}
	_, limited := isRateLimitFailure(err)
	return limited
}

func isNonRetryableAccountFailure(err error) bool {
	if isAuthOrRateLimitFailure(err) || isInsufficientCreditsFailure(err) || IsModerationError(err) {
		return true
	}
	if _, ok := IsUpstreamStreamError(err); ok {
		return true
	}
	return false
}

func (s *GenerationService) recordFailure(ctx context.Context, accountID int64) {
	s.recordFailureWithOptions(ctx, accountID, false, true)
}

func (s *GenerationService) recordFailureWithTouch(ctx context.Context, accountID int64, touchUsed bool) {
	s.recordFailureWithOptions(ctx, accountID, touchUsed, true)
}

func (s *GenerationService) recordFailureWithOptions(ctx context.Context, accountID int64, touchUsed, allowBan bool) {
	var err error
	if touchUsed {
		err = s.db.RecordAccountGenerationResult(ctx, accountID, "music", false)
	} else {
		err = s.db.IncrementAccountStat(ctx, accountID, "music", false)
	}
	if err != nil || !allowBan {
		return
	}
	threshold := 3
	if cfg, err := s.db.GetAdminConfigSnapshot(ctx); err == nil && cfg != nil && cfg.ErrorBan > 0 {
		threshold = cfg.ErrorBan
	}
	account, err := s.db.GetAccount(ctx, accountID)
	if err != nil || account.ConsecutiveErrorCount < threshold {
		return
	}
	_ = s.db.SetAccountActive(ctx, accountID, false)
}

func (s *GenerationService) failLog(ctx context.Context, logID, accountID int64, reqPayload []byte, start time.Time, err error) {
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
	writeCtx := ctx
	var cancel context.CancelFunc
	if ctx.Err() != nil {
		writeCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	_ = s.db.UpdateRequestLog(writeCtx, logID, domain.RequestLog{
		AccountID:       &accountID,
		RequestBody:     string(reqPayload),
		ResponseBody:    string(resp),
		ResponseExcerpt: truncate(string(resp), 2048),
		StatusCode:      statusCode,
		DurationMS:      time.Since(start).Milliseconds(),
		StatusText:      statusText,
		Progress:        100,
		ErrorSummary:    errText,
	})
}

func truncate(value string, max int) string {
	if len(value) <= max {
		return value
	}
	return value[:max] + fmt.Sprintf("... [truncated %d bytes]", len(value)-max)
}
