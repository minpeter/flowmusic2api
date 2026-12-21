package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAudioGenerationsDryRunAndInpaintFallback(t *testing.T) {
	var upstreamHits atomic.Int32
	var seenRegionEdits bool
	var upstreamBase string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		switch {
		case r.URL.Path == "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Part.ToolName == "lyria__write_song_plan" {
				if re, ok := body.Part.Args["region_edits"].([]any); ok && len(re) == 1 {
					seenRegionEdits = true
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"conversation_id":"conv-inpaint","job_id":"job-%s"}`, body.Part.ToolName)
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__write_song_plan/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-inp\"}}}\n\ndata: [DONE]\n\n")
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__generate_song/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-inp-1\"}}}\n\ndata: [DONE]\n\n")
		case r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"clips":{"clip-inp-1":{"id":"clip-inp-1","title":"Inpaint Clip","audio_url":"%s/inp.mp3","wav_url":"%s/inp.wav","duration":{"status":"completed","value":"30.0"}}}}`, upstreamBase, upstreamBase)
		case r.URL.Path == "/inp.mp3" || r.URL.Path == "/inp.wav":
			w.Header().Set("Content-Type", "audio/mpeg")
			_, _ = w.Write([]byte("ID3mock"))
		default:
			http.Error(w, `{"detail":"not found"}`, http.StatusNotFound)
		}
	}))
	upstreamBase = upstream.URL
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) /v1/audio/generations & /v1/music/generations honor dry_run without touching upstream
	for _, path := range []string{"/v1/audio/generations", "/v1/music/generations"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"model":"lyria-4-direct","prompt":"warm acoustic guitar","dry_run":true}`))
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"dry_run":true`) || !strings.Contains(rec.Body.String(), `"estimated_credits":5`) {
			t.Fatalf("%s dry_run failed: code=%d body=%s", path, rec.Code, rec.Body.String())
		}
	}
	// Budget exceeded dry_run returns 402
	overReq := httptest.NewRequest(http.MethodPost, "/v1/audio/generations", strings.NewReader(`{"model":"lyria-4","prompt":"jazz","dry_run":true,"max_credits":1}`))
	overReq.Header.Set("Authorization", "Bearer studio-key")
	overRec := httptest.NewRecorder()
	handler.ServeHTTP(overRec, overReq)
	if overRec.Code != http.StatusPaymentRequired || upstreamHits.Load() != 0 {
		t.Fatalf("dry_run budget guard expected 402 & 0 hits, got code=%d hits=%d body=%s", overRec.Code, upstreamHits.Load(), overRec.Body.String())
	}

	// 2) /v1/music/edit inpaint accepts flat start_s/end_s fallback -> region_edits
	inpaintReq := httptest.NewRequest(http.MethodPost, "/v1/music/edit", strings.NewReader(`{"reference_clip_id":"clip-src-1","edit_mode":"inpaint","prompt":"brighter chorus","start_s":10,"end_s":20,"bpm":112,"instrumental":true}`))
	inpaintReq.Header.Set("Authorization", "Bearer studio-key")
	inpaintRec := httptest.NewRecorder()
	handler.ServeHTTP(inpaintRec, inpaintReq)
	if inpaintRec.Code != http.StatusOK {
		t.Fatalf("inpaint start_s/end_s fallback failed: code=%d body=%s", inpaintRec.Code, inpaintRec.Body.String())
	}
	if !seenRegionEdits {
		t.Fatalf("expected lyria__generate_song to receive region_edits from start_s/end_s fallback")
	}
}

func TestChatCompletionsTextOnlyFallback(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/__api/conversation":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"job_id":"job-text-only"}`))
		case r.URL.Path == "/__api/messages/job-text-only/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: conversation_id\ndata: {\"id\":\"conv-chat-1\"}\n\n")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"delta\":\"\",\"part\":{\"part_kind\":\"text\",\"content\":\"<ui-hidden>Conversation started</ui-hidden>Help me brainstorm a tempo first\"}}\n\n")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"delta\",\"delta\":\"\",\"part\":{\"part_kind\":\"text\",\"content\":\"Sure! How about a 90 BPM\"}}\n\n")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"delta\",\"delta\":\"acoustic folk ballad?\",\"part\":{\"part_kind\":\"text\"}}\n\n")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"status\":\"end\",\"delta\":\"\",\"part\":{\"part_kind\":\"text\",\"content\":\"Sure! How about a 90 BPM acoustic folk ballad?\"}}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		default:
			http.Error(w, `{"detail":"not found"}`, http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) Non-streaming chat completion returns 200 OK with clean Producer text reply (no user echo, no duplication)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"lyria-4-fast","messages":[{"role":"user","content":"Help me brainstorm a tempo first"}]}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("non-streaming text fallback expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	var chatResp struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &chatResp); err != nil || len(chatResp.Choices) == 0 {
		t.Fatalf("failed to decode chat response: err=%v body=%s", err, rec.Body.String())
	}
	if got := chatResp.Choices[0].Message.Content; got != "Sure! How about a 90 BPM acoustic folk ballad?" {
		t.Fatalf("expected clean deduplicated assistant reply, got %q", got)
	}

	// 2) Streaming chat completion also returns 200 SSE with content delta & [DONE]
	sReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"lyria-4-fast","stream":true,"messages":[{"role":"user","content":"Help me brainstorm a tempo first"}]}`))
	sReq.Header.Set("Authorization", "Bearer studio-key")
	sRec := httptest.NewRecorder()
	handler.ServeHTTP(sRec, sReq)
	if sRec.Code != http.StatusOK || !strings.Contains(sRec.Body.String(), "90 BPM acoustic folk ballad") || !strings.Contains(sRec.Body.String(), "data: [DONE]") {
		t.Fatalf("streaming text fallback failed: code=%d body=%s", sRec.Code, sRec.Body.String())
	}
}

func TestDirectVertexPredictRoutes(t *testing.T) {
	var upstreamBase string
	wavPayload := []byte("RIFF\x24\x00\x00\x00WAVEfmt ")
	mp3Payload := []byte("ID3\x03\x00\x00\x00\x00\x00\x00vertexmp3")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string `json:"tool_name"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"conversation_id":"conv-vtx","job_id":"job-%s"}`, body.Part.ToolName)
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__write_song_plan/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":{\"song_plan_id\":\"plan-vtx\"}}}\n\ndata: [DONE]\n\n")
		case strings.HasPrefix(r.URL.Path, "/__api/messages/job-lyria__generate_song/stream"):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: part\ndata: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-vtx-1\"}}}\n\ndata: [DONE]\n\n")
		case r.URL.Path == "/__api/clips":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"clips":{"clip-vtx-1":{"id":"clip-vtx-1","title":"Vertex Dawn","audio_url":"%s/vtx.mp3","wav_url":"%s/vtx.wav","duration":{"status":"completed","value":"30.0"}}}}`, upstreamBase, upstreamBase)
		case r.URL.Path == "/__api/download/audio/clip-vtx-1":
			if r.URL.Query().Get("format") == "mp3" {
				w.Header().Set("Content-Type", "audio/mpeg")
				_, _ = w.Write(mp3Payload)
			} else {
				w.Header().Set("Content-Type", "audio/wav")
				_, _ = w.Write(wavPayload)
			}
		case r.URL.Path == "/vtx.wav":
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write(wavPayload)
		case r.URL.Path == "/vtx.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			_, _ = w.Write(mp3Payload)
		default:
			http.Error(w, `{"detail":"not found"}`, http.StatusNotFound)
		}
	}))
	upstreamBase = upstream.URL
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	// 1) Official Vertex AI full path with lyria-002 alias + x-goog-api-key + default WAV output
	fullPath := "/v1/projects/my-gcp-proj/locations/us-central1/publishers/google/models/lyria-002:predict"
	req := httptest.NewRequest(http.MethodPost, fullPath, strings.NewReader(`{"instances":[{"prompt":"Cinematic strings","negative_prompt":"drums","instrumental":true,"duration_s":30}],"parameters":{"mode":"direct"}}`))
	req.Header.Set("x-goog-api-key", "studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("vertex full path failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Predictions []struct {
			BytesBase64Encoded string  `json:"bytesBase64Encoded"`
			MimeType           string  `json:"mimeType"`
			ClipID             string  `json:"clipId"`
			Title              string  `json:"title"`
			DurationSeconds    float64 `json:"durationSeconds"`
		} `json:"predictions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || len(resp.Predictions) != 1 {
		t.Fatalf("invalid vertex response: err=%v body=%s", err, rec.Body.String())
	}
	decoded, err := base64.StdEncoding.DecodeString(resp.Predictions[0].BytesBase64Encoded)
	if err != nil || string(decoded) != string(wavPayload) || resp.Predictions[0].MimeType != "audio/wav" {
		t.Fatalf("unexpected vertex wav payload: err=%v mime=%q bytes=%q", err, resp.Predictions[0].MimeType, string(decoded))
	}

	// 2) Short /v1beta/models/lyria-4-direct:predict requesting MP3
	shortReq := httptest.NewRequest(http.MethodPost, "/v1beta/models/lyria-4-direct:predict", strings.NewReader(`{"instances":[{"prompt":"Lo-fi piano"}],"parameters":{"output_mime_type":"audio/mpeg"}}`))
	shortReq.Header.Set("Authorization", "Bearer studio-key")
	shortRec := httptest.NewRecorder()
	handler.ServeHTTP(shortRec, shortReq)
	if shortRec.Code != http.StatusOK {
		t.Fatalf("vertex short path failed: code=%d body=%s", shortRec.Code, shortRec.Body.String())
	}
	resp.Predictions = nil
	_ = json.Unmarshal(shortRec.Body.Bytes(), &resp)
	decodedMP3, _ := base64.StdEncoding.DecodeString(resp.Predictions[0].BytesBase64Encoded)
	if string(decodedMP3) != string(mp3Payload) || resp.Predictions[0].MimeType != "audio/mpeg" {
		t.Fatalf("unexpected vertex mp3 payload: mime=%q bytes=%q", resp.Predictions[0].MimeType, string(decodedMP3))
	}

	// 3) Dry-run on Vertex full path returns 200 with estimated_credits
	dryReq := httptest.NewRequest(http.MethodPost, fullPath, strings.NewReader(`{"instances":[{"prompt":"Dry test"}],"parameters":{"dry_run":true}}`))
	dryReq.Header.Set("x-goog-api-key", "studio-key")
	dryRec := httptest.NewRecorder()
	handler.ServeHTTP(dryRec, dryReq)
	if dryRec.Code != http.StatusOK || !strings.Contains(dryRec.Body.String(), `"dry_run":true`) || !strings.Contains(dryRec.Body.String(), `"model":"lyria-4"`) {
		t.Fatalf("vertex dry_run failed: code=%d body=%s", dryRec.Code, dryRec.Body.String())
	}
}
