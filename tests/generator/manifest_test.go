package generator_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

type exportManifest struct {
	Seed   int64 `json:"seed"`
	Config struct {
		StartDate         string `json:"start_date"`
		Days              int    `json:"days"`
		VoiceCount        int    `json:"voice_count"`
		SMSCount          int    `json:"sms_count"`
		Clean             bool   `json:"clean"`
		Window            string `json:"window"`
		SubscribersSHA256 string `json:"subscribers_sha256"`
	} `json:"config"`
	Files []struct {
		Name    string `json:"name"`
		Records int    `json:"records"`
		SHA256  string `json:"sha256"`
	} `json:"files"`
}

func TestGeneratorWritesManifestForZeroEvents(t *testing.T) {
	dir := t.TempDir()
	cfg := generator.Config{
		OutputDir:       dir,
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            -7,
		Clean:           true,
	}
	if err := generator.GenerateCSV(cfg); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "manifest.json" {
		t.Fatalf("expected only manifest.json after a run with zero events, got %v, error %v", entries, err)
	}
	manifest, _ := readManifest(t, dir)
	if manifest.Files == nil || len(manifest.Files) != 0 {
		t.Fatalf("expected an empty files array, got %#v", manifest.Files)
	}
	settings := manifest.Config
	if manifest.Seed != -7 || settings.StartDate != generator.DefaultStartDate || settings.Days != generator.DefaultDays ||
		settings.VoiceCount != 0 || settings.SMSCount != 0 || !settings.Clean {
		t.Fatalf("unexpected manifest seed or configuration: seed=%d, config=%+v", manifest.Seed, settings)
	}
}

func readManifest(t *testing.T, dir string) (exportManifest, []byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest exportManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("cannot parse manifest.json: %v", err)
	}
	return manifest, data
}

func fileSHA256(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
