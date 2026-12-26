package mediation

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// Keep the exact record bytes for cdr_raw. Input is already in memory for SHA-256.
type cdrReader struct {
	data   []byte
	reader *csv.Reader
}

func newCDRReader(data []byte) *cdrReader {
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	return &cdrReader{data: data, reader: r}
}

func (r *cdrReader) readHeader() ([]string, map[string]int, error) {
	return readCSVHeader(r.reader)
}

func readCSVHeader(reader *csv.Reader) ([]string, map[string]int, error) {
	header, err := reader.Read()
	if err != nil {
		return nil, nil, fmt.Errorf("read CSV header: %w", err)
	}
	indices := make(map[string]int, len(header))
	for i, h := range header {
		key := strings.TrimSpace(h)
		if !utf8.ValidString(key) || strings.ContainsRune(key, 0) || key == "" {
			return nil, nil, fmt.Errorf("invalid CSV column at position %d", i+1)
		}
		if _, exists := indices[key]; exists {
			return nil, nil, fmt.Errorf("duplicate CSV column %q", key)
		}
		indices[key] = i
	}
	for _, key := range columns {
		if _, ok := indices[key]; !ok {
			return nil, nil, fmt.Errorf("missing required CSV column %q", key)
		}
	}
	if len(header) != len(columns) {
		return nil, nil, fmt.Errorf("unexpected CSV columns: got %d, want %d", len(header), len(columns))
	}
	return header, indices, nil
}

func (r *cdrReader) read() ([]string, []byte, error) {
	start := r.reader.InputOffset()
	row, err := r.reader.Read()
	if err == io.EOF {
		return nil, nil, io.EOF
	}
	raw := bytes.TrimLeft(r.data[start:r.reader.InputOffset()], "\r\n")
	// A broken opening quote can consume several subsequent CDRs. Only rewind
	// after a parse error, so well-formed quoted multiline fields still work.
	if err != nil {
		if i := bytes.IndexByte(raw, '\n'); i >= 0 && i+1 < len(raw) {
			next := int(r.reader.InputOffset()) - len(raw) + i + 1
			*r = *newCDRReader(r.data[next:])
			raw = raw[:i+1]
		}
	}
	return row, raw, err
}

func rowError(raw []byte, parseErr error, fields, want int) string {
	switch {
	case !utf8.Valid(raw):
		return "invalid UTF-8"
	case bytes.IndexByte(raw, 0) >= 0:
		return "NUL byte in CSV record"
	case parseErr != nil:
		return fmt.Sprintf("malformed CSV: %v", parseErr)
	case fields != want:
		return fmt.Sprintf("got %d fields, want %d", fields, want)
	}
	return ""
}

// Emit a fixed-width, valid UTF-8 rejection both on first import and recovery.
// The unmodified input is retained separately in cdr_raw.
func rejectedRecord(raw []byte, width int, reason string) []string {
	fields, err := csv.NewReader(bytes.NewReader(raw)).Read()
	out := make([]string, width+1)
	if err != nil || len(fields) > width {
		out[0] = strings.TrimRight(string(raw), "\r\n")
	} else {
		copy(out, fields)
	}
	for i := range out[:width] {
		out[i] = strings.ReplaceAll(strings.ToValidUTF8(out[i], "\uFFFD"), "\x00", "\uFFFD")
	}
	out[width] = reason
	return out
}
