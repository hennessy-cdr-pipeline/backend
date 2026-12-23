package generator

import (
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"time"
)

const (
	DefaultStartDate = "2026-01-01"
	DefaultDays      = 365
)

// Period describes a range of calendar days in Moscow time.
type Period struct {
	StartDate string // YYYY-MM-DD, inclusive
	Days      int    // 30–365
}

type eventSchedule struct {
	start             time.Time
	days              int
	cumulativeWeights []int
	minuteWeights     []float64
}

var weekdayHourWeights = [24]int{
	1, 1, 1, 1, 1, 1, 2, 4, 8, 10, 7, 5,
	5, 5, 5, 5, 6, 9, 12, 12, 9, 6, 4, 2,
}

var weekendHourWeights = [24]int{
	1, 1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 6,
	7, 6, 5, 5, 5, 6, 7, 8, 7, 5, 3, 2,
}

func newEventSchedule(period *Period, profile *LoadProfile) (eventSchedule, error) {
	if period == nil {
		period = &Period{StartDate: DefaultStartDate, Days: DefaultDays}
	}
	start, err := periodStart(*period)
	if err != nil {
		return eventSchedule{}, err
	}

	if profile != nil {
		week, err := weekWeights(*profile)
		if err != nil {
			return eventSchedule{}, err
		}
		// Scale first so even very large finite percentages cannot overflow.
		scale := slices.Max(week)
		weights := make([]float64, period.Days*minutesPerDay)
		var total float64
		offset := int(start.Weekday()) * minutesPerDay
		for i := range weights {
			total += week[(offset+i)%len(week)] / scale
			weights[i] = total
		}
		return eventSchedule{start: start, days: period.Days, minuteWeights: weights}, nil
	}

	cumulative := make([]int, 0, period.Days*24)
	total := 0
	for offset := 0; offset < period.Days; offset++ {
		day := start.AddDate(0, 0, offset).Weekday()
		weights := weekdayHourWeights
		if day == time.Saturday || day == time.Sunday {
			weights = weekendHourWeights
		}
		for _, weight := range weights {
			total += weight
			cumulative = append(cumulative, total)
		}
	}
	return eventSchedule{start: start, days: period.Days, cumulativeWeights: cumulative}, nil
}

// ValidatePeriod validates the date and duration before accepting generation work.
func ValidatePeriod(period Period) error {
	_, err := periodStart(period)
	return err
}

func periodStart(period Period) (time.Time, error) {
	if period.Days < 30 || period.Days > 365 {
		return time.Time{}, fmt.Errorf("длительность периода должна быть от 30 до 365 дней, получено %d", period.Days)
	}
	moscow := time.FixedZone("MSK", 3*60*60)
	start, err := time.ParseInLocation(time.DateOnly, period.StartDate, moscow)
	if err != nil {
		return time.Time{}, fmt.Errorf("некорректная дата начала %q, ожидается YYYY-MM-DD: %w", period.StartDate, err)
	}
	for _, entity := range recordingEntities {
		if start.Add(entity.clockSkew).Year() < 0 {
			return time.Time{}, fmt.Errorf("дата начала с учётом смещения часов %s выходит за пределы формата RFC3339", entity.name)
		}
	}
	if start.AddDate(0, 0, period.Days).Year() > 9999 {
		return time.Time{}, fmt.Errorf("конец периода выходит за пределы формата RFC3339")
	}
	return start, nil
}

func (s eventSchedule) sample(rng *rand.Rand) time.Time {
	if w := s.minuteWeights; len(w) > 0 {
		draw := rng.Float64() * w[len(w)-1]
		minute := sort.Search(len(w), func(i int) bool { return w[i] > draw })
		return s.start.Add(time.Duration(min(minute, len(w)-1)) * time.Minute)
	}
	total := s.cumulativeWeights[len(s.cumulativeWeights)-1]
	hour, _ := slices.BinarySearch(s.cumulativeWeights, 1+rng.Intn(total))
	minute := rng.Intn(60)
	return s.start.Add(time.Duration(hour)*time.Hour + time.Duration(minute)*time.Minute)
}
