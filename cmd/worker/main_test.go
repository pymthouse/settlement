package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/lifecycle"
	"github.com/pymthouse/settlement/internal/openmeter"
)

func TestRunConfiguredStopsWhenCancelled(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := testWorkerConfig()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- runConfigured(ctx, log, cfg)
	}()

	select {
	case code := <-done:
		t.Fatalf("worker returned %d before cancel", code)
	case <-time.After(time.Second):
		cancel()
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("cancelled worker exited %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop after cancel")
	}
}

func TestRunConfiguredReturnsOnStoreErrors(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	badRedis := testWorkerConfig()
	badRedis.Dedupe.RedisURL = "not-a-redis-url"
	if code := runConfigured(ctx, log, badRedis); code != 1 {
		t.Fatalf("bad redis exit = %d", code)
	}

	badSASL := testWorkerConfig()
	badSASL.Kafka.SASLMechanism = "nope"
	if code := runConfigured(ctx, log, badSASL); code != 1 {
		t.Fatalf("bad sasl exit = %d", code)
	}

	off := testWorkerConfig()
	off.PaymentBridge = nil
	stores, err := openBridgeStores(off, log)
	if err != nil || stores.marks != nil || stores.bind != nil {
		t.Fatalf("bridge off stores = %+v, %v", stores, err)
	}
	stores.closers = []io.Closer{errCloser{}}
	stores.close(log)
}

type errCloser struct{}

func (errCloser) Close() error { return errors.New("close failed") }

func TestWorkerStoresRejectABadRedisURL(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := testWorkerConfig()
	cfg.Dedupe.RedisURL = "not-a-redis-url"

	if _, err := openClaims(cfg, log); err == nil {
		t.Fatal("openClaims accepted a bad redis url")
	}
	if _, err := openBridgeStores(cfg, log); err == nil {
		t.Fatal("openBridgeStores accepted a bad redis url")
	}
}

func TestOpenKafkaRejectsAnUnknownSASLMechanism(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := testWorkerConfig()
	cfg.Kafka.SASLMechanism = "nope"
	if _, _, err := openKafka(cfg, log); err == nil {
		t.Fatal("openKafka accepted an unknown SASL mechanism")
	}
}

func TestGrantBindAndRefillConfigs(t *testing.T) {
	base := config.Dedupe{KeyPrefix: "settlement:dedupe:", TTL: time.Hour}
	bridge := &config.PaymentBridge{RefillLookback: 48 * time.Hour}

	got := grantBindConfig(base)
	if got.TTL != lifecycle.GrantBindLease {
		t.Fatalf("grant bind ttl = %s", got.TTL)
	}
	if !strings.HasSuffix(got.KeyPrefix, "grant-bind:") {
		t.Fatalf("grant bind prefix = %q", got.KeyPrefix)
	}
	if base.KeyPrefix != "settlement:dedupe:" {
		t.Fatal("grantBindConfig mutated its input")
	}

	marks := refillMarksConfig(base, bridge)
	if marks.TTL != 72*time.Hour {
		t.Fatalf("refill mark ttl = %s", marks.TTL)
	}
}

func TestObservabilityRoutes(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := testWorkerConfig()
	om := openmeter.New(config.OpenMeter{BaseURL: "http://127.0.0.1:1", Timeout: time.Second})
	handler := observabilityRoutes(cfg, om, log)

	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
	}
}

func TestCloseQuietlyLogsAFailure(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	closeQuietly(log, "dedupe store close", func() error { return errors.New("closed") })
}

func testWorkerConfig() config.Worker {
	return config.Worker{
		MetricsAddr:       "127.0.0.1:0",
		ShutdownTimeout:   time.Second,
		Lanes:             2,
		LaneBuffer:        4,
		CommitInterval:    time.Second,
		ReconcileInterval: 0,
		Kafka: config.Kafka{
			Brokers:             []string{"127.0.0.1:1"},
			TopicOpenMeter:      "om",
			TopicStripe:         "stripe",
			TopicCollectRequest: "collect",
			ConsumerGroup:       "settlement-test",
			DialTimeout:         200 * time.Millisecond,
			WriteTimeout:        time.Second,
			RequiredAcks:        1,
		},
		OpenMeter: config.OpenMeter{BaseURL: "http://127.0.0.1:1", Timeout: time.Second},
		Stripe: config.Stripe{
			APIBase:   "http://127.0.0.1:1",
			SecretKey: "sk_test_worker",
			Timeout:   time.Second,
		},
		Dedupe: config.Dedupe{KeyPrefix: "settlement:dedupe:", TTL: time.Hour, Timeout: time.Second},
		PaymentBridge: &config.PaymentBridge{
			PrivateURL:     "http://127.0.0.1:1",
			Token:          "token",
			RefillLookback: 168 * time.Hour,
		},
	}
}
