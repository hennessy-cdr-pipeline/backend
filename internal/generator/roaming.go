package generator

import (
	"math/rand"
	"time"
)

type roamingTrip struct {
	start time.Time
	end   time.Time
}

func (trip roamingTrip) contains(at time.Time) bool {
	return !at.Before(trip.start) && at.Before(trip.end)
}

func planRoamingTrips(subscribers []subscriber, start time.Time, days int, rng *rand.Rand) []roamingTrip {
	trips := make([]roamingTrip, len(subscribers))
	minTravelers := (len(subscribers) + 9) / 10 // Round 10% up.
	maxTravelers := len(subscribers) / 5        // Round 20% down.
	if maxTravelers == 0 {
		return trips
	}

	var preferred, others []int
	for _, index := range rng.Perm(len(subscribers)) {
		if subscribers[index].profile == "roamer" {
			preferred = append(preferred, index)
		} else {
			others = append(others, index)
		}
	}
	count := min(maxTravelers, max(minTravelers, len(preferred)))
	selected := append(preferred, others...)[:count]
	const minTripDays, maxTripDays = 3, 14
	for _, index := range selected {
		duration := minTripDays + rng.Intn(maxTripDays-minTripDays+1)
		firstDay := rng.Intn(days - duration + 1)
		trips[index] = roamingTrip{
			start: start.AddDate(0, 0, firstDay),
			end:   start.AddDate(0, 0, firstDay+duration),
		}
	}
	return trips
}
