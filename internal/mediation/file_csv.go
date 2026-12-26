package mediation

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"hash"
	"io"
)

// The parser can read ahead. A separate reader supplies exact source bytes
// and hashes only bytes consumed, so retrying after a bad quote hashes once.
type fileCDRReader struct {
	source                    io.ReaderAt
	size, offset, parserStart int64
	parser                    *csv.Reader
	raw                       *bufio.Reader
	digest                    hash.Hash
}

func newFileCDRReader(source io.ReaderAt, size int64) *fileCDRReader {
	return &fileCDRReader{
		source: source, size: size, digest: sha256.New(),
		raw: bufio.NewReaderSize(io.NewSectionReader(source, 0, size), 64*1024),
	}
}

func (r *fileCDRReader) resetParser() {
	r.parserStart = r.offset
	r.parser = csv.NewReader(io.NewSectionReader(r.source, r.offset, r.size-r.offset))
	r.parser.FieldsPerRecord = -1
}

func (r *fileCDRReader) header() ([]string, map[string]int, error) {
	bom := []byte("\ufeff")
	if prefix, _ := r.raw.Peek(len(bom)); bytes.Equal(prefix, bom) {
		if _, err := r.consume(int64(len(bom)), false); err != nil {
			return nil, nil, err
		}
	}
	r.resetParser()
	header, indices, err := readCSVHeader(r.parser)
	if err != nil {
		return nil, nil, err
	}
	_, err = r.consume(r.parser.InputOffset(), false)
	return header, indices, err
}

// On malformed records the first physical line is rejected. A valid quoted
// multiline record still consumes all of its lines. Blank lines are hashed
// but excluded from the raw CDR, matching the in-memory CSV reader.
func (r *fileCDRReader) read() (row []string, raw []byte, parseErr, sourceErr error) {
	row, parseErr = r.parser.Read()
	end := r.parserStart + r.parser.InputOffset()
	var syntax *csv.ParseError
	switch {
	case parseErr == io.EOF:
		_, sourceErr = r.consume(end-r.offset, false)
	case errors.As(parseErr, &syntax):
		raw, sourceErr = r.consumeBadRecord(end - r.offset)
		if sourceErr == nil && r.offset < end {
			r.resetParser()
		}
	case parseErr != nil:
		sourceErr = parseErr
	default:
		raw, sourceErr = r.consume(end-r.offset, true)
	}
	return row, bytes.TrimLeft(raw, "\r\n"), parseErr, sourceErr
}

func (r *fileCDRReader) consume(n int64, keep bool) ([]byte, error) {
	if !keep {
		count, err := io.CopyN(r.digest, r.raw, n)
		r.offset += count
		return nil, err
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r.raw, data); err != nil {
		return nil, err
	}
	r.digest.Write(data)
	r.offset += n
	return data, nil
}

func (r *fileCDRReader) consumeBadRecord(n int64) ([]byte, error) {
	var raw []byte
	hasContent := false
	for n > 0 {
		b, err := r.raw.ReadByte()
		if err != nil {
			return nil, err
		}
		r.offset++
		n--
		raw = append(raw, b)
		hasContent = hasContent || b != '\r' && b != '\n'
		if b == '\n' && hasContent {
			break
		}
	}
	r.digest.Write(raw)
	return raw, nil
}

func (r *fileCDRReader) checksum() string {
	return hex.EncodeToString(r.digest.Sum(nil))
}
