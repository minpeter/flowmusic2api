package domain

import "testing"

func TestGenerationModelsUseAllowedFlowMusicModes(t *testing.T) {
	allowed := map[string]bool{
		"onboarding": true,
		"standard":   true,
		"tiny":       true,
		"mini":       true,
	}
	for _, model := range GenerationModels() {
		if !allowed[model.FlowMusicMode] {
			t.Fatalf("model %s uses unsupported FlowMusic mode %q", model.ID, model.FlowMusicMode)
		}
		if model.SelectedModel == "" {
			t.Fatalf("model %s missing FlowMusic selected_model", model.ID)
		}
	}
}

func TestResolveGenerationModelLyria35Aliases(t *testing.T) {
	tests := map[string]string{
		"":                 "lyria-4",
		"lyria":            "lyria",
		"lyria-3.5":        "lyria",
		"lyria-fast":       "lyria-fast",
		"lyria-3.5-fast":   "lyria-fast",
		"lyria-direct":     "lyria-direct",
		"lyria-3.5-direct": "lyria-direct",
		// Deprecated Lyria 3 Pro aliases resolve to active Lyria 3.5 equivalents.
		"lyria-pro":        "lyria",
		"lyria-3-pro":      "lyria",
		"lyria-pro-fast":   "lyria-fast",
		"lyria-pro-direct": "lyria-direct",
	}
	for input, wantID := range tests {
		got, ok := ResolveGenerationModel(input)
		if !ok || got.ID != wantID {
			t.Fatalf("ResolveGenerationModel(%q) = %+v ok=%v, want id %q", input, got, ok, wantID)
		}
	}
	standard, _ := ResolveGenerationModel("lyria")
	if standard.SelectedModel != "Lyria 3.5" || standard.MaxDurationSeconds != 240.0 || standard.MaxUploadBytes != 41943040 {
		t.Fatalf("lyria spec mismatch: %+v", standard)
	}
	fast, _ := ResolveGenerationModel("lyria-fast")
	if fast.SelectedModel != "Lyria 3.5" || fast.FlowMusicModelName != "producer:fast" {
		t.Fatalf("lyria-fast spec mismatch: %+v", fast)
	}
	l4, _ := ResolveGenerationModel("lyria-4")
	if !l4.IsDefault || l4.MaxDurationSeconds != 307.2 || l4.MaxUploadBytes != 62914560 || l4.SampleRateHz != 48000 {
		t.Fatalf("lyria-4 spec mismatch: %+v", l4)
	}
	for _, m := range GenerationModels() {
		if m.SelectedModel == "Lyria 3 Pro" {
			t.Fatalf("retired Lyria 3 Pro must not remain in active GenerationModels(): %+v", m)
		}
	}
}

func TestResolveGenerationModelLyria4Aliases(t *testing.T) {
	tests := map[string]struct {
		id       string
		selected string
		upstream string
	}{
		"lyria-4":          {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria4":           {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4.0":        {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4-standard": {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4-fast":     {id: "lyria-4-fast", selected: "Lyria 4", upstream: "producer:fast"},
		"lyria4-fast":      {id: "lyria-4-fast", selected: "Lyria 4", upstream: "producer:fast"},
	}
	for input, want := range tests {
		got, ok := ResolveGenerationModel(input)
		if !ok {
			t.Fatalf("ResolveGenerationModel(%q) = false, want true", input)
		}
		if got.ID != want.id || got.SelectedModel != want.selected || got.FlowMusicModelName != want.upstream {
			t.Fatalf("ResolveGenerationModel(%q) = %+v, want %+v", input, got, want)
		}
	}
}

func TestTierMaxConcurrency(t *testing.T) {
	tests := map[string]int{
		"member":  16,
		"Member":  16,
		"plus":    12,
		"starter": 8,
		"free":    2,
		"":        1,
		"custom":  1,
	}
	for tier, want := range tests {
		if got := TierMaxConcurrency(tier); got != want {
			t.Fatalf("TierMaxConcurrency(%q) = %d, want %d", tier, got, want)
		}
	}
}
