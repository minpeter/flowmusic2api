package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"flowmusic2api/internal/domain"
)

func makeTestJWTWithSub(sub string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	pay := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"sub":%q,"exp":2524608000}`, sub)))
	return hdr + "." + pay + ".sig"
}

func TestStudioExtendedDSPEffectsRecipeModifyAndTools(t *testing.T) {
	media := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mp4")
		_, _ = w.Write([]byte("audio-bytes"))
	}))
	t.Cleanup(media.Close)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__api/producer/tools":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{{"name": "audio__apply_effect"}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/recipes/create":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"recipe_id": "rcp-42"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/conversation":
			var body struct {
				ClientContext map[string]any `json:"client_context"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.ClientContext["current_song_id"] != "clip-src" {
				http.Error(w, "missing current_song_id in client_context", 400)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":          "job-audio__modify_song",
				"conversation_id": "conv-mod",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/producer/tool-call":
			var body struct {
				Part struct {
					ToolName string         `json:"tool_name"`
					Args     map[string]any `json:"args"`
				} `json:"part"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id":          "job-" + body.Part.ToolName,
				"conversation_id": "conv-ext",
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/__api/messages/job-"):
			tool := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/__api/messages/job-"), "/stream")
			w.Header().Set("Content-Type", "text/event-stream")
			var content string
			switch tool {
			case "audio__apply_effect":
				content = `{"result_clip_id":"clip-fx-1"}`
			case "audio__render_edit":
				content = `{"clip_outputs":[{"clip_id":"clip-rcp-1","title":"Rendered"}]}`
			case "audio__modify_song":
				content = `{"clip_id":"clip-mod-1"}`
			case "image__create_image":
				content = `{"image_id":"img-wide","image_url":"https://media.flowmusic.app/assets/img-wide.jpg"}`
			default:
				content = `{"ok":true,"tool":"` + tool + `"}`
			}
			_, _ = fmt.Fprintf(w, "event: part\ndata: {\"status\":\"final\",\"part\":{\"part_kind\":\"tool-return\",\"tool_name\":%q,\"content\":%s}}\n\nevent: final\ndata: {}\n\n", tool, content)
		case r.Method == http.MethodPost && r.URL.Path == "/__api/clips":
			var body struct {
				ClipIDs []string `json:"clip_ids"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			clipsMap := map[string]any{}
			for _, id := range body.ClipIDs {
				clipsMap[id] = map[string]any{"id": id, "title": "Out " + id, "audio_url": media.URL + "/" + id + ".m4a"}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": clipsMap})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/image/upload":
			if err := r.ParseMultipartForm(4 << 20); err != nil {
				http.Error(w, "bad multipart", 400)
				return
			}
			f, _, err := r.FormFile("image")
			if err != nil {
				http.Error(w, "missing image field", 400)
				return
			}
			_ = f.Close()
			if r.FormValue("image_type") != "clip" {
				http.Error(w, "missing image_type", 400)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"image_id": "img-up-1"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)
	_ = db.UpdateCacheConfig(context.Background(), domain.CacheConfig{Enabled: false})

	post := func(path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1) Chained clip DSP effect
	if rec := post("/v1/music/clips/clip-src/effect", `{"effects":[{"node_type":"Reverb","room_size":0.6},{"node_type":"Fade","fade_out_s":2.0}],"title":"Reverb Fade"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-fx-1") {
		t.Fatalf("clip dsp effect failed: %d %s", rec.Code, rec.Body.String())
	}
	// Invalid DSP node must return 400
	if rec := post("/v1/music/clips/clip-src/effect", `{"effects":[{"node_type":"BogusNode"}]}`); rec.Code != 400 {
		t.Fatalf("invalid dsp node expected 400, got %d", rec.Code)
	}

	// 2) Multi-clip Join/Mix arbitrary DSP graph
	joinGraph := `{"graph":[{"node_type":"Input","node_id":"a","track_id":"clip-1"},{"node_type":"Input","node_id":"b","track_id":"clip-2"},{"node_type":"Join","node_id":"j","input_ids":["a","b"]},{"node_type":"Output","input_ids":["j"]}],"title":"Joined"}`
	if rec := post("/v1/music/effect", joinGraph); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-fx-1") {
		t.Fatalf("graph effect failed: %d %s", rec.Code, rec.Body.String())
	}

	// 3) Full 27-node recipe DAG render
	recipeBody := `{"nodes":[{"node_type":"Input","clip_id":"clip-src","input_ids":[],"output_ids":["input"]},{"node_type":"CoverSong","input_ids":["input"],"output_ids":["p"],"instruction":"jazz","strength":0.5},{"node_type":"Output","input_ids":["p"],"output_ids":["output"],"title":"Jazz"}],"instruction":"jazz","title":"Jazz"}`
	if rec := post("/v1/music/recipes/render", recipeBody); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-rcp-1") {
		t.Fatalf("recipe render failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4) Free-form modify
	if rec := post("/v1/music/clips/clip-src/modify", `{"prompt":"add warm brass section"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "clip-mod-1") {
		t.Fatalf("modify failed: %d %s", rec.Code, rec.Body.String())
	}

	// 5) Producer tools catalog + allowlisted execution + blocked tool rejection
	getReq := httptest.NewRequest(http.MethodGet, "/v1/music/tools?upstream=1", nil)
	getReq.Header.Set("Authorization", "Bearer studio-key")
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)
	if getRec.Code != 200 || !strings.Contains(getRec.Body.String(), "Bitcrusher") || !strings.Contains(getRec.Body.String(), "upstream_tools") {
		t.Fatalf("tools catalog failed: %d %s", getRec.Code, getRec.Body.String())
	}
	if rec := post("/v1/music/tools/songs__list_trending", `{"args":{}}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "songs__list_trending") {
		t.Fatalf("run allowed tool failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := post("/v1/music/tools/users__delete_everything", `{"args":{}}`); rec.Code != 400 {
		t.Fatalf("unlisted tool expected 400, got %d", rec.Code)
	}

	// 6) Advanced cover image with aspect_ratio -> image__create_image
	if rec := post("/v1/music/cover", `{"prompt":"wide synth landscape","aspect_ratio":"16:9"}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), "img-wide") {
		t.Fatalf("advanced cover image failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := post("/v1/music/cover", `{"prompt":"bad ratio","aspect_ratio":"99:1"}`); rec.Code != 400 {
		t.Fatalf("invalid aspect_ratio expected 400, got %d", rec.Code)
	}

	// 7) Multipart image upload (exact `image` + `image_type` upstream fields)
	var formBuf bytes.Buffer
	mw := multipart.NewWriter(&formBuf)
	fw, _ := mw.CreateFormFile("file", "cover.png")
	// Minimal PNG header so DetectContentType identifies image/png
	_, _ = fw.Write([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0})
	_ = mw.WriteField("image_type", "clip")
	_ = mw.Close()
	upReq := httptest.NewRequest(http.MethodPost, "/v1/music/images/upload", &formBuf)
	upReq.Header.Set("Authorization", "Bearer studio-key")
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upRec := httptest.NewRecorder()
	handler.ServeHTTP(upRec, upReq)
	if upRec.Code != 200 || !strings.Contains(upRec.Body.String(), "img-up-1") {
		t.Fatalf("image upload failed: %d %s", upRec.Code, upRec.Body.String())
	}
}

func TestStudioExtendedPlaylistsProjectsDiscoverAndMonoLibrary(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/user-sub-123/playlists":
			_ = json.NewEncoder(w).Encode(map[string]any{"playlists": []map[string]any{{"id": "pl-1", "name": "My Mix"}}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/playlists":
			_ = json.NewEncoder(w).Encode(map[string]any{"playlist": map[string]any{"id": "pl-2", "name": "New Mix"}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/playlists/pl-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "pl-2", "clips": []any{}})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/playlists/pl-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"playlist": map[string]any{"id": "pl-2", "name": "Renamed Mix"}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/playlists/add":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodDelete && r.URL.Path == "/__api/playlists/pl-2/songs":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/playlists/clips/reorder":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/playlist/favorite":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodDelete && r.URL.Path == "/__api/playlists/pl-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/projects":
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]any{{"id": "prj-1", "title": "Album"}}})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/projects":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": map[string]any{"id": "prj-2", "title": "EP"}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/projects/prj-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "prj-2", "title": "EP"})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/projects/prj-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "prj-2", "title": "EP v2"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/projects/prj-2/clips/ids":
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_ids": []string{"clip-1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/projects/prj-2/conversations":
			_ = json.NewEncoder(w).Encode(map[string]any{"conversations": []any{}})
		case r.Method == http.MethodDelete && r.URL.Path == "/__api/projects/prj-2":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/playlists/trending/weekly":
			_ = json.NewEncoder(w).Encode(map[string]any{"playlists": []map[string]any{{"id": "tr-1"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/featured/playlists":
			_ = json.NewEncoder(w).Encode(map[string]any{"playlists": []map[string]any{{"id": "ft-1"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/featured/clips/featured":
			_ = json.NewEncoder(w).Encode(map[string]any{"clips": []map[string]any{{"id": "fc-1"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/suggestions":
			_ = json.NewEncoder(w).Encode([]string{"lo-fi beats"})
		case r.Method == http.MethodPost && r.URL.Path == "/__api/v2/generations/user_clip_state_preference":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-1/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"cost_by_model": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/conversations/conv-1/clip_count":
			_ = json.NewEncoder(w).Encode(map[string]any{"clip_count": 3})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/library/audio":
			if r.URL.Query().Get("asset_type") == "" {
				http.Error(w, "asset_type required", 422)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/library/text":
			if r.URL.Query().Get("asset_type") == "" {
				http.Error(w, "asset_type required", 422)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/mono/persona":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "Producer"})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/mono/persona":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "SynthMaster"})
		case r.Method == http.MethodGet && r.URL.Path == "/__api/users/settings/custom-instructions":
			_ = json.NewEncoder(w).Encode(map[string]any{"instructions": "prefer analog synths"})
		case r.Method == http.MethodPatch && r.URL.Path == "/__api/users/settings/custom-instructions":
			_ = json.NewEncoder(w).Encode(map[string]any{"instructions": "updated"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	if _, err := db.CreateAccount(context.Background(), domain.Account{
		Email:        "jwt-sub@example.test",
		ProtocolMode: "bearer",
		FlowBearer:   makeTestJWTWithSub("user-sub-123"),
		IsActive:     true,
		Credits:      100,
	}); err != nil {
		t.Fatalf("CreateAccount() error = %v", err)
	}

	call := func(method, path, body string) *httptest.ResponseRecorder {
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, rdr)
		req.Header.Set("Authorization", "Bearer studio-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	checks := []struct {
		method string
		path   string
		body   string
		code   int
		want   string
	}{
		{http.MethodGet, "/v1/music/playlists", "", 200, "pl-1"},
		{http.MethodPost, "/v1/music/playlists", `{"name":"New Mix"}`, 200, "pl-2"},
		{http.MethodGet, "/v1/music/playlists/pl-2", "", 200, "pl-2"},
		{http.MethodPatch, "/v1/music/playlists/pl-2", `{"name":"Renamed Mix"}`, 200, "Renamed Mix"},
		{http.MethodPost, "/v1/music/playlists/pl-2/clips", `{"clip_ids":["c1"]}`, 200, "ok"},
		{http.MethodPost, "/v1/music/playlists/pl-2/reorder", `{"clip_ids":["c1"]}`, 200, "ok"},
		{http.MethodDelete, "/v1/music/playlists/pl-2/clips", `{"clip_ids":["c1"]}`, 200, "ok"},
		{http.MethodPost, "/v1/music/playlists/pl-2/favorite", `{"is_favorite":true}`, 200, "true"},
		{http.MethodDelete, "/v1/music/playlists/pl-2", "", 200, "pl-2"},
		{http.MethodGet, "/v1/music/projects", "", 200, "prj-1"},
		{http.MethodPost, "/v1/music/projects", `{"title":"EP","description":"demo"}`, 200, "prj-2"},
		{http.MethodGet, "/v1/music/projects/prj-2", "", 200, "prj-2"},
		{http.MethodPatch, "/v1/music/projects/prj-2", `{"title":"EP v2"}`, 200, "EP v2"},
		{http.MethodGet, "/v1/music/projects/prj-2/clips", "", 200, "clip-1"},
		{http.MethodGet, "/v1/music/projects/prj-2/conversations", "", 200, "conversations"},
		{http.MethodDelete, "/v1/music/projects/prj-2", "", 200, "prj-2"},
		{http.MethodGet, "/v1/music/discover/trending/weekly", "", 200, "tr-1"},
		{http.MethodGet, "/v1/music/discover/trending/yearly", "", 400, "unsupported period"},
		{http.MethodGet, "/v1/music/discover/featured/playlists", "", 200, "ft-1"},
		{http.MethodGet, "/v1/music/discover/featured/clips?filter=featured", "", 200, "fc-1"},
		{http.MethodGet, "/v1/music/discover/featured/clips?filter=bogus", "", 400, "unsupported discover filter"},
		{http.MethodGet, "/v1/music/discover/suggestions", "", 200, "lo-fi"},
		{http.MethodPost, "/v1/music/clips/c1/preference", `{"preference_state":"liked"}`, 200, "ok"},
		{http.MethodPost, "/v1/music/clips/c1/preference", `{"preference_state":"invalid"}`, 400, "unsupported preference_state"},
		{http.MethodGet, "/v1/music/conversations/conv-1/usage", "", 200, "cost_by_model"},
		{http.MethodGet, "/v1/music/conversations/conv-1/clip-count", "", 200, `"clip_count":3`},
		{http.MethodGet, "/v1/music/library/audio?asset_type=Sound", "", 200, "data"},
		{http.MethodGet, "/v1/music/library/text?asset_type=Lyrics", "", 200, "data"},
		{http.MethodGet, "/v1/music/persona", "", 200, "Producer"},
		{http.MethodPatch, "/v1/account/persona", `{"name":"SynthMaster"}`, 200, "SynthMaster"},
		{http.MethodGet, "/v1/account/custom-instructions", "", 200, "prefer analog synths"},
		{http.MethodPatch, "/v1/account/custom-instructions", `{"instructions":"updated"}`, 200, "updated"},
	}
	for _, tc := range checks {
		rec := call(tc.method, tc.path, tc.body)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.want) {
			t.Fatalf("%s %s => status=%d (want %d), body=%s (want %q)", tc.method, tc.path, rec.Code, tc.code, rec.Body.String(), tc.want)
		}
	}
}

func TestModerationForbiddenMapsToHTTP400WithoutCooldown(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/__api/playlists":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"detail":"That text was flagged by moderation and cannot be used."}`))
		case r.Method == http.MethodGet && r.URL.Path == "/__api/clips/auth-user":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"clips":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	_, db, handler := newStudioTestServer(t, upstream.URL)
	seedStudioTestAccount(t, db)

	req := httptest.NewRequest(http.MethodPost, "/v1/music/playlists", strings.NewReader(`{"name":"Test","description":"R3"}`))
	req.Header.Set("Authorization", "Bearer studio-key")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "moderation") {
		t.Fatalf("moderation 403 expected HTTP 400, got %d %s", rec.Code, rec.Body.String())
	}

	// Follow-up read must succeed immediately with zero cooldown.
	req2 := httptest.NewRequest(http.MethodGet, "/v1/music/clips?limit=1", nil)
	req2.Header.Set("Authorization", "Bearer studio-key")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("follow-up GET /v1/music/clips expected 200 (0s cooldown), got %d %s", rec2.Code, rec2.Body.String())
	}
}
