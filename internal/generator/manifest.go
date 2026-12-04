package generator

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

type cdrManifest struct {
	Seed   int64          `json:"seed"`
	Config manifestConfig `json:"config"`
	Files  []manifestFile `json:"files"`
}

type manifestConfig struct {
	StartDate         string `json:"start_date"`
	Days              int    `json:"days"`
	VoiceCount        int    `json:"voice_count"`
	SMSCount          int    `json:"sms_count"`
	Clean             bool   `json:"clean"`
	Window            string `json:"window"`
	SubscribersSHA256 string `json:"subscribers_sha256"`
}

type manifestFile struct {
	Name    string `json:"name"`
	Records int    `json:"records"`
	SHA256  string `json:"sha256"`
}

func writeManifest(dir string, manifest cdrManifest) (err error) {
	tmpPath := filepath.Join(dir, ".manifest.json.tmp")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(tmpPath))
		}
	}()
	encoder := json.NewEncoder(f)
	encoder.SetIndent("", "  ")
	if err := errors.Join(encoder.Encode(manifest), f.Close()); err != nil {
		return err
	}
	// Publish the manifest once it and all CSV files have been written and closed.
	return os.Rename(tmpPath, filepath.Join(dir, "manifest.json"))
}
