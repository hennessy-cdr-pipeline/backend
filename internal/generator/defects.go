package generator

import (
	"math"
	"math/rand"
	"time"
)

const longCallSeconds = 5 * 60

type defectPlan struct {
	rng               *rand.Rand
	remainingFailures int
	partials          defectSampler
	duplicates        defectSampler
	late              defectSampler
}

func newDefectPlan(voiceCount, smsCount int, rng *rand.Rand, cfg *DefectConfig) *defectPlan {
	total := float64(voiceCount + smsCount)
	p := &defectPlan{
		rng:               rng,
		remainingFailures: min(voiceCount, int(math.Round(total*0.05)), int(total*0.08)),
		partials:          defectSampler{blockSize: 67},
		duplicates:        defectSampler{blockSize: 133},
		late:              defectSampler{blockSize: 67},
	}
	if cfg != nil {
		if v := cfg.FailedAttempts; v != nil {
			p.remainingFailures = min(voiceCount, int(math.Round(total*(*v)/100)))
		}
		p.partials.setRate(cfg.PartialRecords, rng)
		p.duplicates.setRate(cfg.Duplicates, rng)
		p.late.setRate(cfg.LateRecords, rng)
	}
	return p
}

func (p *defectPlan) failCall(remainingCalls int) bool {
	if p.remainingFailures == 0 || p.rng.Intn(remainingCalls) >= p.remainingFailures {
		return false
	}
	p.remainingFailures--
	return true
}

// Preserve the seeded legacy block sampler when a rate is omitted.
// For an explicit rate carry the fractional count between eligible records.
// A random initial phase avoids always choosing the end of each block.
type defectSampler struct {
	percent   *float64
	phase     float64
	blockSize int
	remaining int
	selected  int
}

func (s *defectSampler) setRate(percent *float64, rng *rand.Rand) {
	s.percent = percent
	if percent != nil && *percent > 0 && *percent < 100 {
		s.phase = rng.Float64() * 100
	}
}

func (s *defectSampler) pick(rng *rand.Rand) bool {
	if s.percent != nil {
		s.phase += *s.percent
		if s.phase >= 100 {
			s.phase -= 100
			return true
		}
		return false
	}
	if s.remaining == 0 {
		s.remaining = s.blockSize
		s.selected = rng.Intn(s.blockSize)
	}
	s.remaining--
	return s.remaining == s.selected
}

type streamOutput struct {
	emit     func(CDRRecord)
	sequence int
	defects  *defectPlan
}

func (o *streamOutput) writeEvent(record CDRRecord, simulatedStart time.Time, remainingInStream int) {
	if p := o.defects; p != nil && record.DurationSec > 0 {
		if p.failCall(remainingInStream) {
			record.CauseForTerm = "UNSUCCESSFUL_ATTEMPT"
			record.DurationSec = 0
		} else if record.DurationSec >= longCallSeconds && p.partials.pick(p.rng) {
			for _, part := range splitCall(record, simulatedStart) {
				o.writeRecord(part)
			}
			return
		}
	}
	o.writeRecord(record)
}

func splitCall(record CDRRecord, simulatedStart time.Time) [3]CDRRecord {
	var parts [3]CDRRecord
	sectionSeconds := record.DurationSec / len(parts)
	for i, partialType := range [...]string{"FIRST", "INTERMEDIATE", "LAST"} {
		elapsed := time.Duration(i*sectionSeconds) * time.Second
		part := record
		part.SequenceNumber = i + 1
		part.PartialType = partialType
		part.StartTime = record.StartTime.Add(elapsed)
		part.IngestTime = record.IngestTime.Add(elapsed)
		part.SourceFile = dailyCDRFilename(record.RecordingEntity, simulatedStart.Add(elapsed))
		if partialType == "LAST" {
			part.DurationSec = record.DurationSec - i*sectionSeconds
		} else {
			part.DurationSec = sectionSeconds
			part.CauseForTerm = "PARTIAL_RECORD"
		}
		parts[i] = part
	}
	return parts
}

func (o *streamOutput) writeRecord(record CDRRecord) {
	o.sequence++
	record.RecordID = fieldRecordID(o.sequence)
	p := o.defects
	if p != nil && p.late.pick(p.rng) {
		record.IngestTime = record.IngestTime.Add(6*time.Hour + time.Duration(p.rng.Intn(6*60+1))*time.Minute)
	}
	o.emit(record)
	if p != nil && p.duplicates.pick(p.rng) {
		o.emit(record)
	}
}
