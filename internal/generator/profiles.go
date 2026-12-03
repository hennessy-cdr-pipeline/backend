package generator

type activityWeights struct {
	voice, sms int
}

func profileWeights(profile string) activityWeights {
	switch profile {
	case "business":
		return activityWeights{voice: 8, sms: 5}
	case "light_user":
		return activityWeights{voice: 1, sms: 1}
	case "roamer":
		return activityWeights{voice: 3, sms: 2}
	case "heavy_user":
		return activityWeights{voice: 2, sms: 3}
	default:
		// Private is also the baseline for custom profiles in existing subscriber files.
		return activityWeights{voice: 4, sms: 4}
	}
}

func cumulativeSubscriberWeights(subscribers []subscriber) (voice, sms []int) {
	voice = make([]int, len(subscribers))
	sms = make([]int, len(subscribers))
	var total activityWeights
	for i, subscriber := range subscribers {
		weights := profileWeights(subscriber.profile)
		total.voice += weights.voice
		total.sms += weights.sms
		voice[i] = total.voice
		sms[i] = total.sms
	}
	return voice, sms
}
