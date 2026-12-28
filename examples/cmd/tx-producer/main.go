package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mat-sik/saga-go/examples/internal/adapters/kafka"
	"github.com/mat-sik/saga-go/examples/internal/config"
	"github.com/mat-sik/saga-go/examples/internal/otel/kotelinit"
	"github.com/mat-sik/saga-go/examples/internal/otel/otelinit"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"
)

func main() {
	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	conf, err := config.NewTxProducer(ctx)
	if err != nil {
		slog.Error("reading tx-producer config", "err", err)
		return 1
	}

	if conf.OTelCollectorHost != "" {
		var shutdown otelinit.ShutdownFunc
		shutdown, err = otelinit.InitOTelSDK(ctx, conf.OTelCollectorHost, conf.OTelServiceName)
		if err != nil {
			slog.Error("initializing OTel SDK", "err", err)
			return 1
		}
		defer func() {
			if err = shutdown(context.Background()); err != nil {
				slog.Error("shutting down OTel SDK", "err", err)
			}
		}()
	}

	if conf.PyroscopeURL != "" {
		var stopProfiler otelinit.ShutdownFunc
		stopProfiler, err = otelinit.InitProfiler(conf.PyroscopeURL, conf.OTelServiceName)
		if err != nil {
			slog.Error("initializing profiler", "err", err)
			return 1
		}
		defer func() {
			if err = stopProfiler(context.Background()); err != nil {
				slog.Error("stopping profiler", "err", err)
			}
		}()
	}

	kOTelService := kotelinit.NewKOTel()

	opts := []kgo.Opt{
		kgo.SeedBrokers(conf.KafkaSeeds...),
		kgo.WithHooks(kOTelService.Hooks()...),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		slog.Error("creating franz-go client", "err", err)
		return 1
	}
	defer client.Close()

	generator, err := newRecordGenerator(
		conf.TransactionsTopic,
		conf.Currencies,
		conf.PlayerIDAmount,
		conf.TransactionIDAmount,
		conf.DaysAmount,
		conf.MaxValue,
	)
	if err != nil {
		slog.Error("creating record generator", "err", err)
		return 1
	}

	records := make([]*kgo.Record, 0, conf.ProduceAmount+conf.ProducePoissonPillAmount)
	for range conf.ProduceAmount {
		record, err := generator.generateRecord()
		if err != nil {
			slog.Error("creating record", "err", err)
			return 1
		}

		records = append(records, record)
	}

	for range conf.ProducePoissonPillAmount {
		record, err := generator.generatePoisonPillRecord()
		if err != nil {
			slog.Error("creating poison pill record", "err", err)
			return 1
		}
		records = append(records, record)
	}

	tracer := otelinit.NewTracer()

	if produceErr := produce(ctx, tracer, client, records, conf.ProduceRate); produceErr != nil {
		slog.Error("producing records", "err", produceErr)
		return 1
	}

	return 0
}

func produce(ctx context.Context, tracer trace.Tracer, client *kgo.Client, records []*kgo.Record, produceRate int) (err error) {
	const (
		spanName = "kafka.publish.record"
		errDesc  = "publish record failed"
	)

	errs := make([]error, len(records))

	limiter := rate.NewLimiter(rate.Limit(produceRate), produceRate)

	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		produceErr := errors.Join(errs...)
		if err != nil {
			err = errors.Join(produceErr, err)
		} else {
			err = produceErr
		}
	}()

	for i, record := range records {
		if err = limiter.Wait(ctx); err != nil {
			return fmt.Errorf("waiting on limiter: %w", err)
		}

		spanCtx, span := tracer.Start(ctx, spanName)

		wg.Add(1)
		client.Produce(spanCtx, record, func(record *kgo.Record, err error) {
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, errDesc)
				errs[i] = err
			}
			span.End()
			wg.Done()
		})
	}

	return nil
}

type recordGenerator struct {
	topic          string
	currencies     []string
	playerIDs      []string
	transactionIDs []string
	days           []time.Time
	maxValue       int
}

func newRecordGenerator(
	topic string,
	currencies []string,
	playersIDAmount int,
	transactionIDAmount int,
	daysAmount int,
	maxValue int,
) (recordGenerator, error) {
	playerIDs, err := randomIDs(playersIDAmount)
	if err != nil {
		return recordGenerator{}, err
	}

	transactionIDs, err := randomIDs(transactionIDAmount)
	if err != nil {
		return recordGenerator{}, err
	}

	return recordGenerator{
		topic:          topic,
		currencies:     currencies,
		playerIDs:      playerIDs,
		transactionIDs: transactionIDs,
		days:           nextNDays(daysAmount),
		maxValue:       maxValue,
	}, nil
}

func randomIDs(amount int) ([]string, error) {
	ids := make([]string, amount)
	for i := range amount {
		id, err := randomID()
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}

func nextNDays(amount int) []time.Time {
	days := make([]time.Time, amount)
	now := time.Now()
	for i := range amount {
		day := now.AddDate(0, 0, i)
		days[i] = day
	}
	return days
}

func (g recordGenerator) generatePoisonPillRecord() (*kgo.Record, error) {
	record, err := g.generateRecord()
	if err != nil {
		return nil, err
	}
	record.Value = []byte("poison pill body")
	return record, nil
}

func (g recordGenerator) generateRecord() (*kgo.Record, error) {
	registerRecord := kafka.NewRegisterRecord(g.pickPlayerID(), g.pickCurrency(), g.pickValue(), g.pickDay())
	return g.newRecord(g.pickTransactionID(), registerRecord)
}

func (g recordGenerator) newRecord(transactionID string, registerRecord kafka.RegisterRecord) (*kgo.Record, error) {
	body, err := json.Marshal(registerRecord)
	if err != nil {
		return nil, fmt.Errorf("marshaling %v: %w", registerRecord, err)
	}

	key := transactionID
	return &kgo.Record{
		Key:   []byte(key),
		Value: body,
		Headers: []kgo.RecordHeader{
			{
				Key:   kafka.CmdTypeHeader,
				Value: []byte(kafka.CmdTypeRegister),
			},
		},
		Topic: g.topic,
	}, nil
}

func (g recordGenerator) pickPlayerID() string {
	return pickElFromSlice(g.playerIDs)
}

func (g recordGenerator) pickCurrency() string {
	return pickElFromSlice(g.currencies)
}

func (g recordGenerator) pickDay() time.Time {
	return pickElFromSlice(g.days)
}

func (g recordGenerator) pickTransactionID() string {
	return pickElFromSlice(g.transactionIDs)
}

func (g recordGenerator) pickValue() int {
	return rand.N(g.maxValue) + 1
}

func pickElFromSlice[T any](slice []T) T {
	return slice[rand.N(len(slice))]
}

func randomID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("generating transaction UUIDv7: %w", err)
	}
	return id.String(), err
}
