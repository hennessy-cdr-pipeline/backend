package generator

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

type Config struct {
	OutputPath      string // Single CDR file. Mutually exclusive with OutputDir.
	OutputDir       string // Directory for daily CDR files.
	SubscribersPath string
	// REST runs use the directory pinned in PostgreSQL at registration.
	UseCatalog     bool
	SubscribersCSV io.Reader
	LoadProfile    *LoadProfile
	Defects        *DefectConfig
	Seed           int64
	VoiceCount     int
	SMSCount       int
	Period         *Period
	Clean          bool
	Persist        func(iter.Seq[CDRRecord]) error // Optional persistence for directory exports.
}

// GenerateCSV writes the configured voice and SMS streams to CSV.
func GenerateCSV(cfg Config) error {
	return GenerateCSVContext(context.Background(), cfg)
}

// GenerateCSVContext honors cancellation during simulation and directory export.
func GenerateCSVContext(ctx context.Context, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if (cfg.OutputDir == "") == (cfg.OutputPath == "") {
		return errors.New("укажите ровно один путь вывода: каталог или CSV-файл")
	}
	if cfg.Persist != nil && cfg.OutputDir == "" {
		return errors.New("для сохранения в БД укажите каталог выгрузки CDR")
	}
	if cfg.VoiceCount < 0 || cfg.SMSCount < 0 {
		return errors.New("количество записей не может быть отрицательным")
	}
	if cfg.VoiceCount > math.MaxInt-cfg.SMSCount {
		return errors.New("общее количество событий слишком велико")
	}
	if err := ValidateOptions(nil, cfg.Defects); err != nil {
		return err
	}
	schedule, err := newEventSchedule(cfg.Period, cfg.LoadProfile)
	if err != nil {
		return err
	}
	subscribers, subscribersSHA256, err := loadSubscribers(cfg.SubscribersPath, cfg.SubscribersCSV)
	if err != nil {
		return err
	}
	if len(subscribers) == 0 {
		return errors.New("справочник абонентов пуст")
	}

	if cfg.OutputDir != "" {
		spool, err := newRecordSpool()
		if err != nil {
			return err
		}
		defer spool.Remove()
		var spoolErr error
		if err := generateStreams(ctx, cfg, subscribers, schedule, func(record CDRRecord) {
			if spoolErr == nil {
				spoolErr = spool.Write(record)
			}
		}); err != nil {
			return err
		}
		if spoolErr != nil {
			return spoolErr
		}
		if err := spool.Close(); err != nil {
			return err
		}
		manifest := cdrManifest{
			Seed: cfg.Seed,
			Config: manifestConfig{
				StartDate:         schedule.start.Format(time.DateOnly),
				Days:              schedule.days,
				VoiceCount:        cfg.VoiceCount,
				SMSCount:          cfg.SMSCount,
				Clean:             cfg.Clean,
				Window:            "day",
				SubscribersSHA256: subscribersSHA256,
			},
		}
		return writeWindowFiles(ctx, cfg.OutputDir, spool.Paths(), manifest, cfg.Persist)
	}

	var records []CDRRecord
	name := filepath.Base(cfg.OutputPath)
	if err := generateStreams(ctx, cfg, subscribers, schedule, func(record CDRRecord) {
		record.SourceFile = name
		records = append(records, record)
	}); err != nil {
		return err
	}
	f, err := os.Create(cfg.OutputPath)
	if err != nil {
		return err
	}
	_, err = writeSortedCSV(f, records)
	return err
}

func generateStreams(ctx context.Context, cfg Config, subscribers []subscriber, schedule eventSchedule, emit func(CDRRecord)) error {
	seeds := rand.New(rand.NewSource(cfg.Seed))
	voiceWeights, smsWeights := cumulativeSubscriberWeights(subscribers)
	streams := [...]struct {
		count             int
		seed              int64
		types             [2]string
		cumulativeWeights []int
	}{
		{cfg.VoiceCount, seeds.Int63(), [2]string{"MOC", "MTC"}, voiceWeights},
		{cfg.SMSCount, seeds.Int63(), [2]string{"SMS_MO", "SMS_MT"}, smsWeights},
	}
	trips := planRoamingTrips(subscribers, schedule.start, schedule.days, rand.New(rand.NewSource(seeds.Int63())))
	output := streamOutput{emit: emit}
	if !cfg.Clean {
		output.defects = newDefectPlan(cfg.VoiceCount, cfg.SMSCount, rand.New(rand.NewSource(seeds.Int63())), cfg.Defects)
	}

	sequence := 0
	for _, stream := range streams {
		rng := rand.New(rand.NewSource(stream.seed))
		totalWeight := stream.cumulativeWeights[len(subscribers)-1]
		for i := 0; i < stream.count; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			sequence++
			typ := stream.types[rng.Intn(len(stream.types))]
			// Each subscriber owns an interval whose size is their weight in this stream.
			index, _ := slices.BinarySearch(stream.cumulativeWeights, 1+rng.Intn(totalWeight))
			start := schedule.sample(rng)
			record := newRecord(sequence, typ, subscribers[index], start, trips[index].contains(start), rng)
			output.writeEvent(record, start, stream.count-i)
		}
	}
	return ctx.Err()
}

type subscriber struct {
	msisdn  string
	imsi    string
	mcc     string
	mnc     string
	profile string
}

func loadSubscribers(path string, input io.Reader) ([]subscriber, string, error) {
	if input == nil {
		f, err := os.Open(path)
		if err != nil {
			return nil, "", fmt.Errorf("открыть справочник абонентов %q: %w", path, err)
		}
		defer f.Close()
		input = f
	}

	digest := sha256.New()
	subscribers, err := readSubscribers(io.TeeReader(input, digest))
	if err != nil {
		return nil, "", err
	}
	return subscribers, hex.EncodeToString(digest.Sum(nil)), nil
}

func readSubscribers(input io.Reader) ([]subscriber, error) {
	reader := csv.NewReader(input)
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

func newRecord(sequence int, typ string, served subscriber, simulatedStart time.Time, roaming bool, rng *rand.Rand) CDRRecord {
	entity := fieldRecordingEntity(rng)
	mcc, mnc := served.mcc, served.mnc
	partnerPLMN := ""
	if roaming {
		mcc, mnc = "262", "01"
		if mcc == served.mcc && mnc == served.mnc {
			mnc = "02"
		}
		partnerPLMN = mcc + mnc
	}

	return CDRRecord{
		RecordType:      typ,
		ServedIMSI:      fieldServedIMSI(served),
		ServedMSISDN:    fieldServedMSISDN(served),
		CallingNumber:   fieldCallingNumber(typ, served, sequence),
		CalledNumber:    fieldCalledNumber(typ, served, sequence),
		StartTime:       simulatedStart.Add(entity.clockSkew),
		DurationSec:     fieldDurationSec(typ, rng),
		CauseForTerm:    "NORMAL_RELEASE",
		MCC:             mcc,
		MNC:             mnc,
		LAC:             fieldLAC(rng),
		CellID:          fieldCellID(rng),
		RecordingEntity: entity.name,
		ChargingID:      fieldChargingID(sequence),
		SequenceNumber:  1,
		PartialType:     "NONE",
		IngestTime:      fieldIngestTime(simulatedStart),
		SourceFile:      dailyCDRFilename(entity.name, simulatedStart),
		RoamingFlag:     roaming,
		PartnerPLMN:     partnerPLMN,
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
func fieldOtherNumber(sequence int) string {
	// Preserve the original numbers while keeping the suffix within ten digits.
	const firstSuffix = 9_000_000_000
	const suffixCount = 10_000_000_000
	return fmt.Sprintf("7%010d", (firstSuffix+uint64(sequence))%suffixCount)
}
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
func fieldLAC(rng *rand.Rand) string    { return strconv.Itoa(1 + rng.Intn(65535)) }
func fieldCellID(rng *rand.Rand) string { return fmt.Sprintf("0x%04X", rng.Intn(65536)) }

type recordingEntity struct {
	name      string
	clockSkew time.Duration
}

var recordingEntities = [...]recordingEntity{
	{name: "MSC-MSK-01", clockSkew: 30 * time.Second},
	{name: "MSC-MSK-02", clockSkew: -45 * time.Second},
}

func fieldRecordingEntity(rng *rand.Rand) recordingEntity {
	return recordingEntities[rng.Intn(len(recordingEntities))]
}
func fieldChargingID(sequence int) string       { return fmt.Sprintf("charge-%08d", sequence) }
func fieldIngestTime(start time.Time) time.Time { return start.Add(5 * time.Minute) }
