package generator

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"time"
)

type Config struct {
	OutputPath      string
	SubscribersPath string
	Seed            int64
	VoiceCount      int
	SMSCount        int
	Period          *Period
}

// GenerateCSV creates the configured voice and SMS streams in a single CDR file.
func GenerateCSV(cfg Config) error {
	if cfg.VoiceCount < 0 || cfg.SMSCount < 0 {
		return errors.New("количество записей не может быть отрицательным")
	}
	schedule, err := newEventSchedule(cfg.Period)
	if err != nil {
		return err
	}
	subscribers, err := loadSubscribers(cfg.SubscribersPath)
	if err != nil {
		return err
	}
	if len(subscribers) == 0 {
		return errors.New("справочник абонентов пуст")
	}

	f, err := CreateReport(cfg.OutputPath)
	if err != nil {
		return err
	}
	writeErr := writeStreams(f, cfg, subscribers, schedule)
	return errors.Join(writeErr, f.Close())
}

func writeStreams(f *os.File, cfg Config, subscribers []subscriber, schedule eventSchedule) error {
	seeds := rand.New(rand.NewSource(cfg.Seed))
	voiceWeights, smsWeights := cumulativeSubscriberWeights(subscribers)
	streams := [...]struct {
		count             int
		types             [2]string
		cumulativeWeights []int
	}{
		{cfg.VoiceCount, [2]string{"MOC", "MTC"}, voiceWeights},
		{cfg.SMSCount, [2]string{"SMS_MO", "SMS_MT"}, smsWeights},
	}

	sequence := 0
	for _, stream := range streams {
		rng := rand.New(rand.NewSource(seeds.Int63()))
		totalWeight := stream.cumulativeWeights[len(subscribers)-1]
		for i := 0; i < stream.count; i++ {
			sequence++
			typ := stream.types[rng.Intn(len(stream.types))]
			// Each subscriber owns an interval whose size is their weight in this stream.
			index, _ := slices.BinarySearch(stream.cumulativeWeights, 1+rng.Intn(totalWeight))
			start := schedule.sample(rng)
			if err := AppendRecord(f, newRecord(sequence, typ, subscribers[index], start, rng)); err != nil {
				return err
			}
		}
	}
	return nil
}

type subscriber struct {
	msisdn  string
	imsi    string
	mcc     string
	mnc     string
	profile string
}

func loadSubscribers(path string) ([]subscriber, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("открыть справочник абонентов %q: %w", path, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("прочитать заголовок справочника: %w", err)
	}
	columns := make(map[string]int, len(header))
	for i, name := range header {
		columns[name] = i
	}
	for _, name := range []string{"msisdn", "imsi", "mcc", "mnc", "profile"} {
		if _, ok := columns[name]; !ok {
			return nil, fmt.Errorf("в справочнике отсутствует колонка %q", name)
		}
	}

	var result []subscriber
	for line := 2; ; line++ {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("прочитать строку %d справочника: %w", line, err)
		}
		get := func(name string) string { return row[columns[name]] }
		item := subscriber{
			msisdn: get("msisdn"), imsi: get("imsi"), mcc: get("mcc"), mnc: get("mnc"), profile: get("profile"),
		}
		if item.msisdn == "" || item.imsi == "" || item.mcc == "" || item.mnc == "" || item.profile == "" {
			return nil, fmt.Errorf("пустое обязательное поле в строке %d справочника", line)
		}
		result = append(result, item)
	}
	return result, nil
}

func newRecord(sequence int, typ string, served subscriber, start time.Time, rng *rand.Rand) CDRRecord {
	entity := fieldRecordingEntity(rng)
	partial := fieldPartialType()
	roamingEvent := fieldIsRoamingEvent(typ, served)
	mcc, mnc := fieldMCC(served, roamingEvent), fieldMNC(served, roamingEvent)
	roaming := fieldRoamingFlag(mcc, mnc)

	return CDRRecord{
		RecordID:        fieldRecordID(sequence),
		RecordType:      typ,
		ServedIMSI:      fieldServedIMSI(served),
		ServedMSISDN:    fieldServedMSISDN(served),
		CallingNumber:   fieldCallingNumber(typ, served, sequence),
		CalledNumber:    fieldCalledNumber(typ, served, sequence),
		StartTime:       start,
		DurationSec:     fieldDurationSec(typ, rng),
		CauseForTerm:    fieldCauseForTerm(),
		MCC:             mcc,
		MNC:             mnc,
		LAC:             fieldLAC(rng),
		CellID:          fieldCellID(rng),
		RecordingEntity: entity,
		ChargingID:      fieldChargingID(sequence),
		SequenceNumber:  fieldSequenceNumber(partial),
		PartialType:     partial,
		IngestTime:      fieldIngestTime(start),
		SourceFile:      fieldSourceFile(entity, start),
		RoamingFlag:     roaming,
		PartnerPLMN:     fieldPartnerPLMN(roaming),
	}
}

func fieldRecordID(sequence int) string     { return fmt.Sprintf("cdr-%08d", sequence) }
func fieldServedIMSI(s subscriber) string   { return s.imsi }
func fieldServedMSISDN(s subscriber) string { return s.msisdn }
func fieldCallingNumber(recordType string, s subscriber, sequence int) string {
	if recordType == "MOC" || recordType == "SMS_MO" {
		return s.msisdn
	}
	return fieldOtherNumber(sequence)
}
func fieldCalledNumber(recordType string, s subscriber, sequence int) string {
	if recordType == "MTC" || recordType == "SMS_MT" {
		return s.msisdn
	}
	return fieldOtherNumber(sequence)
}
func fieldOtherNumber(sequence int) string { return fmt.Sprintf("7900%07d", sequence) }
func fieldDurationSec(recordType string, rng *rand.Rand) int {
	if recordType == "SMS_MO" || recordType == "SMS_MT" {
		return 0
	}
	const (
		medianSeconds = 90
		logStdDev     = 1.4
		maxSeconds    = 2 * 60 * 60
	)
	for {
		seconds := math.Round(medianSeconds * math.Exp(logStdDev*rng.NormFloat64()))
		// Resample outliers so the bounds do not accumulate clipped calls.
		if seconds >= 1 && seconds <= maxSeconds {
			return int(seconds)
		}
	}
}
func fieldCauseForTerm() string { return "NORMAL_RELEASE" }
func fieldIsRoamingEvent(recordType string, s subscriber) bool {
	return s.profile == "roamer" && (recordType == "MOC" || recordType == "MTC")
}
func fieldMCC(s subscriber, roaming bool) string {
	if roaming {
		return fieldPartnerMCC()
	}
	return s.mcc
}
func fieldMNC(s subscriber, roaming bool) string {
	if roaming {
		return fieldPartnerMNC()
	}
	return s.mnc
}
func fieldPartnerMCC() string           { return "262" }
func fieldPartnerMNC() string           { return "01" }
func fieldLAC(rng *rand.Rand) string    { return strconv.Itoa(1 + rng.Intn(65535)) }
func fieldCellID(rng *rand.Rand) string { return fmt.Sprintf("0x%04X", rng.Intn(65536)) }
func fieldRecordingEntity(rng *rand.Rand) string {
	entities := [...]string{"MSC-MSK-01", "MSC-MSK-02"}
	return entities[rng.Intn(len(entities))]
}
func fieldChargingID(sequence int) string { return fmt.Sprintf("charge-%08d", sequence) }
func fieldPartialType() string            { return "NONE" }
func fieldSequenceNumber(partialType string) int {
	if partialType == "NONE" {
		return 1
	}
	return 1
}
func fieldIngestTime(start time.Time) time.Time { return start.Add(5 * time.Minute) }
func fieldSourceFile(entity string, start time.Time) string {
	return fmt.Sprintf("%s_%s.csv", entity, start.Format("20060102_15"))
}
func fieldRoamingFlag(mcc, mnc string) bool { return mcc != "250" || mnc != "01" }
func fieldPartnerPLMN(roaming bool) string {
	if !roaming {
		return ""
	}
	return fieldPartnerMCC() + fieldPartnerMNC()
}
