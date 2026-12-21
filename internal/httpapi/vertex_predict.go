package httpapi

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	svc "flowmusic2api/internal/service"

	"github.com/go-chi/chi/v5"
)

const maxVertexPredictAudioBytes = 64 << 20 // 64 MiB safety cap per clip

type vertexPredictInstance struct {
	Prompt           string           `json:"prompt"`
	NegativePrompt   string           `json:"negative_prompt,omitempty"`
	Seed             *int64           `json:"seed,omitempty"`
	Lyrics           string           `json:"lyrics,omitempty"`
	Title            string           `json:"title,omitempty"`
	Instrumental     bool             `json:"instrumental,omitempty"`
	DurationSeconds  int              `json:"duration_seconds,omitempty"`
	DurationS        *float64         `json:"duration_s,omitempty"`
	BPM              int              `json:"bpm,omitempty"`
	PromptStrength   *float64         `json:"prompt_strength,omitempty"`
	SongPlanID       string           `json:"song_plan_id,omitempty"`
	ImageID          string           `json:"image_id,omitempty"`
	ReferenceClipID  string           `json:"reference_clip_id,omitempty"`
	ReferenceClipIDs []string         `json:"reference_clip_ids,omitempty"`
	EditMode         string           `json:"edit_mode,omitempty"`
	StartS           *float64         `json:"start_s,omitempty"`
	EndS             *float64         `json:"end_s,omitempty"`
	ExtendFromS      *float64         `json:"extend_from_s,omitempty"`
	ExtendS          float64          `json:"extend_s,omitempty"`
	RegionEdits      []svc.RegionEdit `json:"region_edits,omitempty"`
	Instruction      string           `json:"instruction,omitempty"`
	ConversationID   string           `json:"conversation_id,omitempty"`
}

type vertexPredictParameters struct {
	SampleCount     int      `json:"sample_count,omitempty"`
	OutputMimeType  string   `json:"output_mime_type,omitempty"`
	MimeType        string   `json:"mime_type,omitempty"`
	AudioFormat     string   `json:"audio_format,omitempty"`
	Mode            string   `json:"mode,omitempty"`
	Protocol        string   `json:"protocol,omitempty"`
	DryRun          bool     `json:"dry_run,omitempty"`
	MaxCredits      *int     `json:"max_credits,omitempty"`
	DurationSeconds int      `json:"duration_seconds,omitempty"`
	DurationS       *float64 `json:"duration_s,omitempty"`
	BPM             int      `json:"bpm,omitempty"`
	Seed            *int64   `json:"seed,omitempty"`
	Instrumental    bool     `json:"instrumental,omitempty"`
	NegativePrompt  string   `json:"negative_prompt,omitempty"`
	PromptStrength  *float64 `json:"prompt_strength,omitempty"`
}

type vertexPredictRequest struct {
	Instances  []vertexPredictInstance `json:"instances"`
	Parameters vertexPredictParameters `json:"parameters,omitempty"`
	DryRun     bool                    `json:"dry_run,omitempty"`
}

func resolveVertexAudioFormat(params vertexPredictParameters) (format string, mimeType string, err error) {
	hint := strings.ToLower(strings.TrimSpace(firstNonEmpty(params.OutputMimeType, params.MimeType, params.AudioFormat)))
	if hint == "" {
		// Official Vertex AI Lyria (:predict) defaults to 48kHz PCM WAV.
		return "wav", "audio/wav", nil
	}
	switch {
	case strings.HasPrefix(hint, "wav") || strings.HasPrefix(hint, "pcm") || strings.Contains(hint, "audio/wav"):
		return "wav", "audio/wav", nil
	case strings.HasPrefix(hint, "mp3") || strings.Contains(hint, "audio/mpeg") || strings.Contains(hint, "audio/mp3"):
		return "mp3", "audio/mpeg", nil
	case strings.HasPrefix(hint, "m4a") || strings.HasPrefix(hint, "aac") || strings.Contains(hint, "audio/mp4"):
		return "m4a", "audio/mp4", nil
	default:
		return "", "", fmt.Errorf("unsupported output_mime_type %q (supported: audio/wav, audio/mpeg, audio/mp4)", hint)
	}
}

// handleVertexPredict serves Google Vertex AI & Gemini Lyria :predict requests directly:
//   - POST /v1beta/models/{model}:predict
//   - POST /v1/models/{model}:predict
//   - POST /v1/projects/{project}/locations/{location}/publishers/{publisher}/models/{model}:predict
//   - POST /v1beta1/projects/{project}/locations/{location}/publishers/{publisher}/models/{model}:predict
func (s *Server) handleVertexPredict(w http.ResponseWriter, r *http.Request) {
	modelAction := strings.TrimSpace(chi.URLParam(r, "modelAction"))
	if !strings.HasSuffix(modelAction, ":predict") {
		writeOpenAIError(w, http.StatusNotFound, fmt.Errorf("unsupported action %q; expected :predict", modelAction))
		return
	}
	rawModel := strings.TrimSpace(strings.TrimSuffix(modelAction, ":predict"))
	if rawModel == "" {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("model name is required before :predict"))
		return
	}
	model, err := normalizeGenerationModel(rawModel)
	if err != nil {
		writeOpenAIError(w, http.StatusNotFound, err)
		return
	}

	var req vertexPredictRequest
	if err := readJSON(r, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}
	if len(req.Instances) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("missing required 'instances[0]' object"))
		return
	}
	inst := req.Instances[0]
	if inst.DurationSeconds == 0 && req.Parameters.DurationSeconds > 0 {
		inst.DurationSeconds = req.Parameters.DurationSeconds
	}
	if inst.DurationS == nil && req.Parameters.DurationS != nil {
		inst.DurationS = req.Parameters.DurationS
	}
	if inst.BPM == 0 && req.Parameters.BPM > 0 {
		inst.BPM = req.Parameters.BPM
	}
	if inst.Seed == nil && req.Parameters.Seed != nil {
		inst.Seed = req.Parameters.Seed
	}
	if !inst.Instrumental && req.Parameters.Instrumental {
		inst.Instrumental = true
	}
	if strings.TrimSpace(inst.NegativePrompt) == "" && strings.TrimSpace(req.Parameters.NegativePrompt) != "" {
		inst.NegativePrompt = req.Parameters.NegativePrompt
	}
	if inst.PromptStrength == nil && req.Parameters.PromptStrength != nil {
		inst.PromptStrength = req.Parameters.PromptStrength
	}
	prompt := sanitizeGenerationPrompt(inst.Prompt)
	hasRefClip := strings.TrimSpace(inst.ReferenceClipID) != "" || len(inst.ReferenceClipIDs) > 0
	if prompt == "" && strings.TrimSpace(inst.Lyrics) == "" && strings.TrimSpace(inst.SongPlanID) == "" && !hasRefClip {
		writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("missing required 'instances[0].prompt'"))
		return
	}

	if strings.TrimSpace(inst.ReferenceClipID) != "" {
		if err := validateClipID(inst.ReferenceClipID); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_id: %w", err))
			return
		}
	}
	for _, cid := range inst.ReferenceClipIDs {
		if err := validateClipID(cid); err != nil {
			writeOpenAIError(w, http.StatusBadRequest, fmt.Errorf("reference_clip_ids: %w", err))
			return
		}
	}

	format, defaultMime, err := resolveVertexAudioFormat(req.Parameters)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, err)
		return
	}

	isEdit := hasRefClip && (strings.TrimSpace(inst.EditMode) != "" || len(inst.RegionEdits) > 0 || inst.StartS != nil || inst.ExtendFromS != nil)
	editMode := strings.TrimSpace(inst.EditMode)
	if isEdit && editMode == "" {
		if len(inst.RegionEdits) > 0 || (inst.StartS != nil && inst.EndS != nil) {
			editMode = "inpaint"
		} else {
			editMode = "extend"
		}
	}

	if req.DryRun || req.Parameters.DryRun {
		mode := strings.TrimSpace(req.Parameters.Mode)
		if mode == "" && (isLyria4DirectModel(model) || isEdit) {
			mode = "direct"
		}
		writeDryRunEstimate(w, model, mode, req.Parameters.Protocol, editMode, req.Parameters.MaxCredits)
		return
	}

	var out svc.GenerationOutput
	if isEdit {
		out, err = s.studio.EditMusic(r.Context(), svc.StudioEditRequest{
			ReferenceClipID:  inst.ReferenceClipID,
			ReferenceClipIDs: inst.ReferenceClipIDs,
			EditMode:         editMode,
			Prompt:           prompt,
			NegativePrompt:   inst.NegativePrompt,
			Model:            model,
			Protocol:         req.Parameters.Protocol,
			ConversationID:   inst.ConversationID,
			Title:            inst.Title,
			Lyrics:           inst.Lyrics,
			BPM:              inst.BPM,
			Instrumental:     inst.Instrumental,
			RegionEdits:      inst.RegionEdits,
			StartS:           inst.StartS,
			EndS:             inst.EndS,
			ExtendFromS:      inst.ExtendFromS,
			ExtendS:          inst.ExtendS,
			PromptStrength:   inst.PromptStrength,
			Seed:             inst.Seed,
			Instruction:      inst.Instruction,
			MaxCredits:       req.Parameters.MaxCredits,
		}, nil)
	} else {
		mode := strings.TrimSpace(req.Parameters.Mode)
		if mode == "" && isLyria4DirectModel(model) {
			mode = "direct"
		}
		refIDs := append([]string{}, inst.ReferenceClipIDs...)
		if cid := strings.TrimSpace(inst.ReferenceClipID); cid != "" {
			refIDs = append([]string{cid}, refIDs...)
		}
		out, err = s.studio.GenerateMusic(r.Context(), svc.StudioGenerateRequest{
			Prompt:           prompt,
			Model:            model,
			Mode:             mode,
			Protocol:         req.Parameters.Protocol,
			ConversationID:   inst.ConversationID,
			SongPlanID:       inst.SongPlanID,
			Title:            inst.Title,
			Lyrics:           inst.Lyrics,
			NegativePrompt:   inst.NegativePrompt,
			BPM:              inst.BPM,
			DurationSeconds:  inst.DurationSeconds,
			DurationS:        inst.DurationS,
			Instrumental:     inst.Instrumental,
			Seed:             inst.Seed,
			PromptStrength:   inst.PromptStrength,
			ImageID:          inst.ImageID,
			ReferenceClipIDs: refIDs,
			RegionEdits:      inst.RegionEdits,
			Instruction:      inst.Instruction,
			MaxCredits:       req.Parameters.MaxCredits,
		}, nil)
	}
	if err != nil {
		writeStudioError(w, err)
		return
	}
	if len(out.Clips) == 0 {
		writeOpenAIError(w, http.StatusBadGateway, fmt.Errorf("upstream returned no music clips"))
		return
	}

	clips := out.Clips
	if req.Parameters.SampleCount > 0 && req.Parameters.SampleCount < len(clips) {
		clips = clips[:req.Parameters.SampleCount]
	}

	type encodedPred struct {
		pred map[string]any
		err  error
	}
	results := make([]encodedPred, len(clips))
	var wg sync.WaitGroup
	for i, clip := range clips {
		wg.Add(1)
		go func(idx int, c svc.ClipOutput) {
			defer wg.Done()
			resp, cleanup, dlErr := s.studio.DownloadClipAudio(r.Context(), c.ID, format)
			if dlErr != nil {
				results[idx] = encodedPred{err: dlErr}
				return
			}
			defer cleanup()
			rawBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxVertexPredictAudioBytes+1))
			if readErr != nil {
				results[idx] = encodedPred{err: readErr}
				return
			}
			if len(rawBytes) > maxVertexPredictAudioBytes {
				results[idx] = encodedPred{err: fmt.Errorf("clip %s exceeds %d byte limit", c.ID, maxVertexPredictAudioBytes)}
				return
			}
			mimeType := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
			if mimeType == "" || mimeType == "application/octet-stream" {
				mimeType = defaultMime
			}
			pred := map[string]any{
				"bytesBase64Encoded": base64.StdEncoding.EncodeToString(rawBytes),
				"mimeType":           mimeType,
			}
			if c.ID != "" {
				pred["clipId"] = c.ID
			}
			if c.Title != "" {
				pred["title"] = c.Title
			}
			if c.DurationSeconds > 0 {
				pred["durationSeconds"] = c.DurationSeconds
			}
			results[idx] = encodedPred{pred: pred}
		}(i, clip)
	}
	wg.Wait()

	predictions := make([]map[string]any, 0, len(results))
	for _, res := range results {
		if res.err != nil {
			writeStudioError(w, res.err)
			return
		}
		predictions = append(predictions, res.pred)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"predictions": predictions,
	})
}
