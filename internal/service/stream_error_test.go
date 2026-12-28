package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flowmusic2api/internal/config"
	"flowmusic2api/internal/domain"
)

func TestStreamMessagesPropagatesUpstreamErrorEvent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		// Exact live FlowMusic SSE frame sequence observed on rejected lyria__write_song_plan.
		_, _ = fmt.Fprint(w,
			"id: 1-0\nevent: begin\ndata: {\"data\": {}}\n\n"+
				"id: 2-0\nevent: conversation_id\ndata: {\"id\": \"conv-err-1\"}\n\n"+
				"id: 3-0\nevent: message\ndata: {\"parts\": [{\"tool_name\": \"lyria__write_song_plan\", \"part_kind\": \"tool-call\"}], \"kind\": \"response\"}\n\n"+
				"id: 4-0\nevent: error\ndata: {\"type\": \"tool_call_failure\", \"message\": \"Error while streaming parts\"}\n\n",
		)
	}))
	defer srv.Close()

	client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
	acc := domain.Account{ID: 1, FlowBearer: "test-jwt"}

	res, err := client.StreamToolCallResult(context.Background(), acc, "job-err-1", nil)
	if err == nil {
		t.Fatalf("expected UpstreamStreamError, got nil (res=%+v)", res)
	}
	serr, ok := IsUpstreamStreamError(err)
	if !ok {
		t.Fatalf("expected IsUpstreamStreamError=true, got %T: %v", err, err)
	}
	if !serr.IsToolCallFailure() {
		t.Fatalf("expected IsToolCallFailure=true, got type=%q code=%q", serr.Type, serr.Code)
	}
	if serr.IsModeration() || IsModerationError(err) {
		t.Fatalf("generic tool_call_failure must not be misclassified as moderation")
	}
	if !strings.Contains(err.Error(), "tool_call_failure") || !strings.Contains(err.Error(), "Error while streaming parts") {
		t.Fatalf("error string missing upstream detail: %q", err.Error())
	}
	if res.ConversationID != "conv-err-1" {
		t.Fatalf("ConversationID = %q, want conv-err-1", res.ConversationID)
	}
	if !isTransientUpstreamFailure(err) {
		t.Fatalf("UpstreamStreamError must be transient so healthy accounts are never banned")
	}
	if !isNonRetryableAccountFailure(err) {
		t.Fatalf("UpstreamStreamError must not be retried against the same finished job_id")
	}
}

func TestStreamMessagesModerationErrorAndEventReset(t *testing.T) {
	t.Run("moderation_error_event", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w,
				"event: error\ndata: {\"type\": \"content_policy\", \"message\": \"Prompt was flagged by moderation\"}\n\n",
			)
		}))
		defer srv.Close()

		client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
		_, err := client.StreamToolCallResult(context.Background(), domain.Account{ID: 1}, "job-mod", nil)
		if err == nil {
			t.Fatalf("expected moderation stream error, got nil")
		}
		if !IsModerationError(err) {
			t.Fatalf("expected IsModerationError=true, got %v", err)
		}
	})

	t.Run("error_event_followed_by_valid_result_fails_closed_while_preserving_partial_result", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			// Blank line after event: error must reset currentEvent so the next untyped data frame parses normally,
			// while still failing closed with the recorded UpstreamStreamError.
			_, _ = fmt.Fprint(w,
				"event: error\ndata: {\"type\": \"transient_notice\", \"message\": \"retrying\"}\n\n"+
					"data: {\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__generate_song\",\"content\":{\"clip_id\":\"clip-recovered-1\"}}}\n\n"+
					"data: [DONE]\n\n",
			)
		}))
		defer srv.Close()

		client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
		res, err := client.StreamToolCallResult(context.Background(), domain.Account{ID: 1}, "job-rec", nil)
		if err == nil {
			t.Fatalf("expected fail-closed UpstreamStreamError even with partial clip, got nil")
		}
		if _, ok := IsUpstreamStreamError(err); !ok {
			t.Fatalf("expected IsUpstreamStreamError=true, got %T: %v", err, err)
		}
		if len(res.ClipIDs) != 1 || res.ClipIDs[0] != "clip-recovered-1" {
			t.Fatalf("ClipIDs = %v, want [clip-recovered-1]", res.ClipIDs)
		}
	})
}

func TestStreamToolCallResultFailureDetailFromNonJSONAndRetryPrompt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w,
			"event: part\ndata: {\"status\":\"end\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":\"lyria__write_song_plan\",\"content\":\"Artist names are not permitted in direct prompts\"}}\n\n"+
				"event: final\ndata: {}\n\n",
		)
	}))
	defer srv.Close()

	client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
	res, err := client.StreamToolCallResult(context.Background(), domain.Account{ID: 1}, "job-text", nil)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.SongPlanID != "" {
		t.Fatalf("expected empty SongPlanID, got %q", res.SongPlanID)
	}
	if got := res.FailureDetail(); !strings.Contains(got, "Artist names are not permitted") {
		t.Fatalf("FailureDetail() = %q, want artist rejection message", got)
	}
}

func TestStreamMonoConversationReturnsUpstreamStreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		payload, _ := json.Marshal(map[string]any{
			"type":    "tool_call_failure",
			"message": "Mono upstream failed",
		})
		_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", payload)
	}))
	defer srv.Close()

	client := NewFlowMusicClient(config.Config{FlowMusicBaseURL: srv.URL, UpstreamTimeout: 5 * time.Second})
	_, err := client.StreamMonoConversation(context.Background(), domain.Account{ID: 1}, "conv-mono-err", nil)
	serr, ok := IsUpstreamStreamError(err)
	if !ok || !serr.IsToolCallFailure() {
		t.Fatalf("expected tool_call_failure UpstreamStreamError, got %T: %v", err, err)
	}
}
