package generator

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// A nil profile keeps the original hourly model. An empty profile is uniform.
type LoadProfile map[string][]PeakInterval

type PeakInterval struct {
	From            string   `json:"from"`
	To              string   `json:"to"`
	IncreasePercent *float64 `json:"increase_percent"`
}

type DefectConfig struct {
	FailedAttempts *float64 `json:"failed_attempts_percent,omitempty"`
	PartialRecords *float64 `json:"partial_records_percent,omitempty"`
	Duplicates     *float64 `json:"duplicates_percent,omitempty"`
	LateRecords    *float64 `json:"late_records_percent,omitempty"`
}

func ValidateOptions(profile *LoadProfile, defects *DefectConfig) error {
	if defects != nil {
		for _, v := range []*float64{defects.FailedAttempts, defects.PartialRecords, defects.Duplicates, defects.LateRecords} {
			if v != nil && (math.IsNaN(*v) || *v < 0 || *v > 100) {
				return fmt.Errorf("defect percentages must be between 0 and 100")
			}
		}
	}
	if profile != nil {
		_, err := weekWeights(*profile)
		return err
	}
	return nil
}

const minutesPerDay = 24 * 60

func minuteOfDay(s string) (int, error) {
	t, err := time.Parse("15:04", s)
	if err != nil || len(s) != 5 {
		return 0, fmt.Errorf("expected HH:MM")
	}
	return t.Hour()*60 + t.Minute(), nil
}

// Index the week from Sunday, as in time.Weekday. A positive slot is
// already assigned, including a zero-percent increase.
func weekWeights(profile LoadProfile) ([]float64, error) {
	weights := make([]float64, 7*minutesPerDay)
	for name, intervals := range profile {
		day := time.Sunday
		for day <= time.Saturday && strings.ToLower(day.String()) != name {
			day++
		}
		if day > time.Saturday || intervals == nil {
			return nil, fmt.Errorf("invalid schedule for %q", name)
		}
		for _, peak := range intervals {
			first, err := minuteOfDay(peak.From)
			if err != nil {
				return nil, fmt.Errorf("invalid from in %s", name)
			}
			end := minutesPerDay
			if peak.To != "24:00" {
				end, err = minuteOfDay(peak.To)
			}
			if err != nil || first >= end {
				return nil, fmt.Errorf("expected from < to in %s", name)
			}
			p := peak.IncreasePercent
			if p == nil || *p < 0 || math.IsNaN(*p) || math.IsInf(*p, 0) {
				return nil, fmt.Errorf("invalid increase_percent in %s", name)
			}
			for i := first; i < end; i++ {
				k := int(day)*minutesPerDay + i
				if weights[k] != 0 {
					return nil, fmt.Errorf("overlapping intervals in %s", name)
				}
				weights[k] = 1 + *p/100
			}
		}
	}
	for i, w := range weights {
		if w == 0 {
			weights[i] = 1
		}
	}
	return weights, nil
}
