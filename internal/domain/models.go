package domain

import (
	"fmt"
	"strings"
	"time"
)

const DefaultGenerationModelID = "lyria-4"

const (
	ProtocolModeRefreshToken = "refresh_token"
	ProtocolModeBearer       = "bearer"
	ProtocolModeProtocol     = "protocol"
)

type GenerationModel struct {
	ID                 string
	Name               string
	Description        string
	FlowMusicModelName string
	FlowMusicMode      string
	// SelectedModel is FlowMusic client_context.selected_model (public_name).
	// Upstream GET /__api/models currently serves "Lyria 4" (default) and "Lyria 3.5".
	SelectedModel      string
	GhostwriterVersion string
	Aliases            []string
	DeprecatedAliases  []string
	// Direct models skip the Producer chat and dispatch verbatim (whitespace-collapsed)
	// through /producer/tool-call (Lyria 4 two-step plan->generate, or audio__create_song).
	Direct             bool
	IsDefault          bool
	MaxDurationSeconds float64
	MaxUploadBytes     int64
	SampleRateHz       int
	OutputFormats      []string
	Capabilities       []string
}

var (
	lyria4Capabilities = []string{
		"song_plan",
		"audio_reference",
		"multi_reference",
		"section_replace",
		"extend",
		"cover",
		"stem_edit",
		"lyric_translation",
		"bpm",
		"seed",
		"prompt_strength",
		"image_reference",
		"lyrics",
		"instrumental",
		"negative_prompt",
		"stems",
		"dsp_effects",
		"multi_turn",
	}
	lyria35Capabilities = []string{
		"lyrics",
		"instrumental",
		"bpm",
		"seed",
		"image_reference",
		"negative_prompt",
		"stems",
		"dsp_effects",
		"multi_turn",
	}
	defaultAudioOutputFormats = []string{"mp3", "wav", "m4a"}
)

var generationModels = []GenerationModel{
	{
		ID:                 "lyria-4",
		Name:               "Lyria 4",
		Description:        "Next-generation flagship model (Lyria 4, 48kHz, up to 307s, audio reference & section/stem editing)",
		FlowMusicModelName: "producer:standard",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 4",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria4", "lyria-4.0", "lyria-4-standard", "lyria-002", "lyria-2", "lyria-base"},
		IsDefault:          true,
		MaxDurationSeconds: 307.2,
		MaxUploadBytes:     62914560,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria4Capabilities,
	},
	{
		ID:                 "lyria-4-fast",
		Name:               "Lyria 4 Fast",
		Description:        "Lyria 4 with fast Producer orchestration (producer:fast, 48kHz, up to 307s)",
		FlowMusicModelName: "producer:fast",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 4",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria4-fast"},
		MaxDurationSeconds: 307.2,
		MaxUploadBytes:     62914560,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria4Capabilities,
	},
	{
		ID:                 "lyria-4-direct",
		Name:               "Lyria 4 Direct",
		Description:        "Lyria 4 direct tool-call mode (lyria__write_song_plan -> lyria__generate_song, no Producer rewrite)",
		FlowMusicModelName: "producer:standard",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 4",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria4-direct"},
		Direct:             true,
		MaxDurationSeconds: 307.2,
		MaxUploadBytes:     62914560,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria4Capabilities,
	},
	{
		ID:                 "lyria",
		Name:               "Lyria 3.5",
		Description:        "Top performing model (Lyria 3.5, 48kHz, up to 240s)",
		FlowMusicModelName: "producer:standard",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 3.5",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria-3.5", "lyria-standard", "flowmusic-producer-standard", "flowmusic-standard", "flowmusic"},
		DeprecatedAliases:  []string{"lyria-pro", "lyria-3-pro", "lyria-3.pro"},
		MaxDurationSeconds: 240.0,
		MaxUploadBytes:     41943040,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria35Capabilities,
	},
	{
		ID:                 "lyria-fast",
		Name:               "Lyria 3.5 Fast",
		Description:        "Lyria 3.5 with fast Producer orchestration (producer:fast, 48kHz, up to 240s)",
		FlowMusicModelName: "producer:fast",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 3.5",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria-3.5-fast"},
		DeprecatedAliases:  []string{"lyria-pro-fast", "lyria-3-pro-fast"},
		MaxDurationSeconds: 240.0,
		MaxUploadBytes:     41943040,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria35Capabilities,
	},
	{
		ID:                 "lyria-direct",
		Name:               "Lyria 3.5 Direct",
		Description:        "Lyria 3.5 direct tool-call mode (audio__create_song, no Producer rewrite)",
		FlowMusicModelName: "producer:standard",
		FlowMusicMode:      "standard",
		SelectedModel:      "Lyria 3.5",
		GhostwriterVersion: "standard",
		Aliases:            []string{"lyria-3.5-direct"},
		DeprecatedAliases:  []string{"lyria-pro-direct", "lyria-3-pro-direct"},
		Direct:             true,
		MaxDurationSeconds: 240.0,
		MaxUploadBytes:     41943040,
		SampleRateHz:       48000,
		OutputFormats:      defaultAudioOutputFormats,
		Capabilities:       lyria35Capabilities,
	},
}

var generationModelIndex map[string]GenerationModel

func init() {
	generationModelIndex = make(map[string]GenerationModel, len(generationModels)*6)
	for _, model := range generationModels {
		generationModelIndex[NormalizeGenerationModelID(model.ID)] = model
		for _, alias := range model.Aliases {
			generationModelIndex[NormalizeGenerationModelID(alias)] = model
		}
		for _, alias := range model.DeprecatedAliases {
			generationModelIndex[NormalizeGenerationModelID(alias)] = model
		}
	}
}

func GenerationModels() []GenerationModel {
	out := make([]GenerationModel, len(generationModels))
	for i, model := range generationModels {
		model.Aliases = append([]string(nil), model.Aliases...)
		model.DeprecatedAliases = append([]string(nil), model.DeprecatedAliases...)
		model.OutputFormats = append([]string(nil), model.OutputFormats...)
		model.Capabilities = append([]string(nil), model.Capabilities...)
		out[i] = model
	}
	return out
}

func ResolveGenerationModel(modelID string) (GenerationModel, bool) {
	normalized := NormalizeGenerationModelID(modelID)
	if normalized == "" {
		normalized = DefaultGenerationModelID
	}
	model, ok := generationModelIndex[normalized]
	return model, ok
}

// TierMaxConcurrency returns FlowMusic's native simultaneous generation limit
// per subscription tier. Unknown/unclassified accounts conservatively default to 1.
func TierMaxConcurrency(tier string) int {
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "member", "ultra", "member-monthly", "member-yearly", "member-2x-monthly":
		return 16
	case "plus", "pro", "plus-monthly", "plus-yearly":
		return 12
	case "starter", "starter-monthly", "starter-yearly":
		return 8
	case "free":
		return 2
	default:
		return 1
	}
}

func NormalizeGenerationModelID(modelID string) string {
	return strings.ToLower(strings.TrimSpace(modelID))
}

type AdminConfig struct {
	ID                int64      `json:"id"`
	Username          string     `json:"admin_username"`
	PasswordHash      string     `json:"-"`
	APIKey            string     `json:"api_key"`
	DebugEnabled      bool       `json:"debug_enabled"`
	ErrorBan          int        `json:"error_ban_threshold"`
	GuestTrialEnabled bool       `json:"guest_trial_enabled"`
	MaxDailyGuestUses     int `json:"max_daily_guest_uses"`
	GuestGlobalDailyLimit int `json:"guest_global_daily_limit"`
	CreatedAt         *time.Time `json:"created_at,omitempty"`
	UpdatedAt         *time.Time `json:"updated_at,omitempty"`
}

type CacheConfig struct {
	ID               int64      `json:"id"`
	Enabled          bool       `json:"enabled"`
	Timeout          int        `json:"timeout"`
	BaseURL          string     `json:"base_url"`
	StorageMode      string     `json:"storage_mode"`
	S3Endpoint       string     `json:"s3_endpoint"`
	S3Region         string     `json:"s3_region"`
	S3Bucket         string     `json:"s3_bucket"`
	S3AccessKey      string     `json:"s3_access_key"`
	S3SecretKey      string     `json:"s3_secret_key"`
	S3UseSSL         bool       `json:"s3_use_ssl"`
	S3ForcePathStyle bool       `json:"s3_force_path_style"`
	S3Prefix         string     `json:"s3_prefix"`
	S3PublicBaseURL  string     `json:"s3_public_base_url"`
	EffectiveBaseURL string     `json:"effective_base_url,omitempty"`
	UpdatedAt        *time.Time `json:"updated_at,omitempty"`
}

func NormalizeCacheStorageMode(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "local":
		return "local", nil
	case "s3":
		return "s3", nil
	case "r2":
		return "r2", nil
	default:
		return "", fmt.Errorf("unsupported cache storage_mode %q (allowed: local, s3, r2)", mode)
	}
}

func IsObjectStorageMode(mode string) bool {
	normalized, err := NormalizeCacheStorageMode(mode)
	return err == nil && (normalized == "s3" || normalized == "r2")
}

type GenerationConfig struct {
	ID           int64      `json:"id"`
	Timeout      int        `json:"timeout"`
	MaxRetries   int        `json:"max_retries"`
	ImageTimeout int        `json:"image_timeout"`
	VideoTimeout int        `json:"video_timeout"`
	UpdatedAt    *time.Time `json:"updated_at,omitempty"`
}

type TokenRefreshConfig struct {
	ID                    int64      `json:"id"`
	Enabled               bool       `json:"enabled"`
	ATAutoRefreshEnabled  bool       `json:"at_auto_refresh_enabled"`
	RefreshIntervalMins   int        `json:"refresh_interval_minutes"`
	RefreshBeforeExpiryMs int        `json:"refresh_before_expiry_seconds"`
	UpdatedAt             *time.Time `json:"updated_at,omitempty"`
}

type CallLogicConfig struct {
	ID        int64      `json:"id"`
	CallMode  string     `json:"call_mode"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

func NormalizeCallMode(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "default":
		return "default", nil
	case "polling":
		return "polling", nil
	default:
		return "", fmt.Errorf("unsupported call_mode %q (allowed: default, polling)", mode)
	}
}

type ProxyConfig struct {
	ID                int64      `json:"id"`
	ProxyEnabled      bool       `json:"proxy_enabled"`
	ProxyURL          string     `json:"proxy_url"`
	MediaProxyEnabled bool       `json:"media_proxy_enabled"`
	MediaProxyURL     string     `json:"media_proxy_url"`
	UpdatedAt         *time.Time `json:"updated_at,omitempty"`
}

type Account struct {
	ID                    int64      `json:"id"`
	Email                 string     `json:"email"`
	Name                  string     `json:"name"`
	Remark                string     `json:"remark"`
	IsActive              bool       `json:"is_active"`
	ProtocolMode          string     `json:"protocol_mode"`
	RefreshToken          string     `json:"refresh_token,omitempty"`
	AccessToken           string     `json:"access_token,omitempty"`
	ProviderToken         string     `json:"provider_token,omitempty"`
	ProviderRefreshToken  string     `json:"provider_refresh_token,omitempty"`
	FlowBearer            string     `json:"flow_bearer,omitempty"`
	Cookies               string     `json:"google_cookies,omitempty"`
	LoginAccount          string     `json:"login_account"`
	LoginPassword         string     `json:"-"`
	ProxyURL              string     `json:"proxy_url"`
	AutoRefreshEnabled    bool       `json:"auto_refresh_enabled"`
	RefreshIntervalMins   int        `json:"refresh_interval_minutes"`
	ExpiresAt             *time.Time `json:"expires_at,omitempty"`
	ATExpires             *time.Time `json:"at_expires,omitempty"`
	LastRefreshAt         *time.Time `json:"last_st_refresh_at,omitempty"`
	LastRefreshResult     string     `json:"last_st_refresh_result"`
	LastUsedAt            *time.Time `json:"last_used_at,omitempty"`
	Credits               int        `json:"credits"`
	CreditsUpdatedAt      *time.Time `json:"credits_updated_at,omitempty"`
	TokensRemaining       float64    `json:"tokens_remaining"`
	SubscriptionTier      string     `json:"user_paygate_tier"`
	UseCount              int        `json:"use_count"`
	MusicCount            int        `json:"music_count"`
	TodayMusicCount       int        `json:"today_music_count"`
	ImageCount            int        `json:"image_count"`
	VideoCount            int        `json:"video_count"`
	ErrorCount            int        `json:"error_count"`
	TodayErrorCount       int        `json:"today_error_count"`
	ConsecutiveErrorCount int        `json:"consecutive_error_count"`
	CreatedAt             *time.Time `json:"created_at,omitempty"`
	UpdatedAt             *time.Time `json:"updated_at,omitempty"`

	// 导入导出兼容字段：保留历史 st/at 命名。
	ST                 string          `json:"st,omitempty"`
	AT                 string          `json:"at,omitempty"`
	ImageEnabled       bool            `json:"image_enabled"`
	VideoEnabled       bool            `json:"video_enabled"`
	UpscaleEnabled     bool            `json:"upscale_enabled"`
	CapabilityFlagsSet bool            `json:"-"`
	ImageConcurrency   int             `json:"image_concurrency"`
	VideoConcurrency   int             `json:"video_concurrency"`
	Revision           int64           `json:"revision"`
	ExplicitFields     map[string]bool `json:"-"`
	ClearFields        map[string]bool `json:"-"`
}

func NormalizeProtocolMode(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "session", "refresh", "supabase":
		return "refresh_token"
	case "at", "access_token", "flow_bearer":
		return "bearer"
	case "protocol", "cookie", "cookies":
		return "protocol"
	default:
		return strings.ToLower(strings.TrimSpace(value))
	}
}

type RequestLog struct {
	ID              int64      `json:"id"`
	AccountID       *int64     `json:"token_id,omitempty"`
	AccountEmail    string     `json:"token_email,omitempty"`
	Operation       string     `json:"operation"`
	RequestBody     string     `json:"request_body,omitempty"`
	ResponseBody    string     `json:"response_body,omitempty"`
	ResponseExcerpt string     `json:"response_body_excerpt,omitempty"`
	StatusCode      int        `json:"status_code"`
	DurationMS      int64      `json:"duration_ms"`
	Duration        float64    `json:"duration"`
	StatusText      string     `json:"status_text"`
	Progress        int        `json:"progress"`
	ErrorSummary    string     `json:"error_summary"`
	CreatedAt       *time.Time `json:"created_at,omitempty"`
	UpdatedAt       *time.Time `json:"updated_at,omitempty"`
}

type DashboardStats struct {
	TotalTokens  int `json:"total_tokens"`
	ActiveTokens int `json:"active_tokens"`
	TotalMusic   int `json:"total_music"`
	TodayMusic   int `json:"today_music"`
	TotalImages  int `json:"total_images"`
	TodayImages  int `json:"today_images"`
	TotalVideos  int `json:"total_videos"`
	TodayVideos  int `json:"today_videos"`
	TotalErrors  int `json:"total_errors"`
	TodayErrors  int `json:"today_errors"`
}

type MediaRef struct {
	OriginalURL string `json:"original_url"`
	URL         string `json:"url"`
	LocalURL    string `json:"local_url,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Size        int64  `json:"size,omitempty"`
}
