// Command worker is the long-lived settlement worker: it consumes the billing
// topics and drives OpenMeter invoices through Stripe.
package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/pymthouse/settlement/internal/admin"
	"github.com/pymthouse/settlement/internal/config"
	"github.com/pymthouse/settlement/internal/dedupe"
	"github.com/pymthouse/settlement/internal/kafkax"
	"github.com/pymthouse/settlement/internal/lifecycle"
	"github.com/pymthouse/settlement/internal/logging"
	"github.com/pymthouse/settlement/internal/metrics"
	"github.com/pymthouse/settlement/internal/openmeter"
	"github.com/pymthouse/settlement/internal/stripe"
	"github.com/pymthouse/settlement/internal/worker"
)

func main() {
	os.Exit(run())
}

// run owns Kafka and dedupe resources so deferred cleanup always runs before
// the process terminates, even on startup or runtime failure.
func run() int {
	log := logging.New("settlement-worker")

	cfg, err := config.LoadWorker()
	if err != nil {
		log.Error("invalid configuration", "error", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return runConfigured(ctx, log, cfg)
}

// runConfigured wires the stores and serves until ctx is cancelled.
func runConfigured(ctx context.Context, log *slog.Logger, cfg config.Worker) int {
	claims, err := openClaims(cfg, log)
	if err != nil {
		return 1
	}
	defer closeQuietly(log, "dedupe store close", claims.Close)

	ensureBillingTopics(cfg, log)

	dlq, readers, err := openKafka(cfg, log)
	if err != nil {
		return 1
	}
	defer closeKafka(log, dlq, readers)

	bridge, err := openBridgeStores(cfg, log)
	if err != nil {
		return 1
	}
	defer bridge.close(log)

	om := openmeter.New(cfg.OpenMeter)
	settler := lifecycle.New(om, stripe.New(cfg.Stripe), cfg.Stripe, log)
	settler.SetPaymentBridge(cfg.PaymentBridge, bridge.marks)
	settler.SetGrantBindLock(bridge.bind)
	runner := worker.New(cfg, log, settler, claims, dlq, readers)
	reconciler := worker.NewReconciler(cfg, log, om, settler)

	return serve(ctx, cfg, log, om, runner, reconciler)
}

func openClaims(cfg config.Worker, log *slog.Logger) (dedupe.Store, error) {
	claims, err := dedupe.New(cfg.Dedupe)
	if err != nil {
		log.Error("dedupe store", "error", err)
		return nil, err
	}
	if cfg.Dedupe.RedisURL == "" {
		log.Warn("no SETTLEMENT_REDIS_URL: using in-process dedupe, which is only correct for a single replica")
	}
	return claims, nil
}

func ensureBillingTopics(cfg config.Worker, log *slog.Logger) {
	// Idempotent and best-effort: a topic that already exists is left alone,
	// and a fresh environment (or a newly added topic, like the collect-
	// request lane) no longer depends on someone remembering to run
	// `settlementctl topics ensure` by hand before the first deploy. Mirrors
	// the identical call in cmd/producer; harmless to run from both.
	ensureCtx, cancelEnsure := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelEnsure()
	if err := kafkax.EnsureTopics(ensureCtx, cfg.Kafka, kafkax.DefaultBillingTopicSpecs(cfg.Kafka)); err != nil {
		log.Warn("ensure billing topics", "error", err)
	}
}

func openKafka(cfg config.Worker, log *slog.Logger) (*kafkax.Publisher, map[string]*kafka.Reader, error) {
	dlq, err := kafkax.NewPublisher(cfg.Kafka)
	if err != nil {
		log.Error("kafka publisher", "error", err)
		return nil, nil, err
	}

	readers := make(map[string]*kafka.Reader, 3)
	for _, topic := range []string{cfg.Kafka.TopicOpenMeter, cfg.Kafka.TopicStripe, cfg.Kafka.TopicCollectRequest} {
		reader, err := kafkax.NewReader(cfg.Kafka, topic, cfg.StartOffset)
		if err != nil {
			log.Error("kafka reader", "topic", topic, "error", err)
			_ = dlq.Close()
			for _, opened := range readers {
				_ = opened.Close()
			}
			return nil, nil, err
		}
		readers[topic] = reader
	}
	return dlq, readers, nil
}

func closeKafka(log *slog.Logger, dlq *kafkax.Publisher, readers map[string]*kafka.Reader) {
	for topic, reader := range readers {
		if err := reader.Close(); err != nil {
			log.Error("kafka reader close", "topic", topic, "error", err)
		}
	}
	if err := dlq.Close(); err != nil {
		log.Error("kafka publisher close", "error", err)
	}
}

// bridgeStores are the Redis leases the M4 bridge needs. Both are nil when
// the bridge is off.
type bridgeStores struct {
	marks   lifecycle.RefillMarks
	bind    lifecycle.GrantBindLock
	closers []io.Closer
}

func (b bridgeStores) close(log *slog.Logger) {
	for _, closer := range b.closers {
		if err := closer.Close(); err != nil {
			log.Error("bridge store close", "error", err)
		}
	}
}

func openBridgeStores(cfg config.Worker, log *slog.Logger) (bridgeStores, error) {
	if cfg.PaymentBridge == nil {
		return bridgeStores{}, nil
	}
	marks, err := dedupe.New(refillMarksConfig(cfg.Dedupe, cfg.PaymentBridge))
	if err != nil {
		log.Error("m4 refill marks store", "error", err)
		return bridgeStores{}, err
	}
	bind, err := dedupe.New(grantBindConfig(cfg.Dedupe))
	if err != nil {
		log.Error("m4 grant bind lock", "error", err)
		_ = marks.Close()
		return bridgeStores{}, err
	}
	return bridgeStores{
		marks:   marks,
		bind:    bind,
		closers: []io.Closer{marks, bind},
	}, nil
}

func serve(ctx context.Context, cfg config.Worker, log *slog.Logger, om *openmeter.Client, runner *worker.Runner, reconciler *worker.Reconciler) int {
	ctx, stop := context.WithCancel(ctx)
	defer stop()

	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           observabilityRoutes(cfg, om, log),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "error", err)
		}
	}()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reconciler.Run(ctx)
	}()

	log.Info("worker starting",
		"brokers", cfg.Kafka.Brokers,
		"group", cfg.Kafka.ConsumerGroup,
		"openmeter", cfg.OpenMeter.BaseURL,
		"charge_model", cfg.Stripe.DefaultChargeModel,
		"metrics_addr", cfg.MetricsAddr,
		"admin_enabled", cfg.Admin.Token != "",
	)

	runErr := runner.Run(ctx)
	stop()
	wg.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("metrics server shutdown", "error", err)
	}
	if runErr != nil {
		log.Error("worker stopped with error", "error", runErr)
		return 1
	}
	log.Info("worker stopped")
	return 0
}

func closeQuietly(log *slog.Logger, label string, closeFn func() error) {
	if err := closeFn(); err != nil {
		log.Error(label, "error", err)
	}
}

func observabilityRoutes(cfg config.Worker, om *openmeter.Client, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ready")
	})
	adminHandler := admin.Handler(admin.Deps{
		Admin:     cfg.Admin,
		Kafka:     cfg.Kafka,
		OpenMeter: om,
		RedisURL:  cfg.Dedupe.RedisURL,
		Log:       log,
	})
	mux.Handle("/admin/", adminHandler)
	mux.Handle("/admin", adminHandler)
	return mux
}

// refillMarksConfig is the dedupe store that remembers final M4 grant refills.
// It shares the event store's Redis and prefix, and keeps a mark a day past
// the sweep's lookback so an invoice never re-enters the window unmarked.
func refillMarksConfig(d config.Dedupe, bridge *config.PaymentBridge) config.Dedupe {
	d.TTL = bridge.RefillLookback + 24*time.Hour
	return d
}

// grantBindConfig is the short lease that serializes freezing and finalizing
// one invoice across replicas. It shares the event store's Redis.
func grantBindConfig(d config.Dedupe) config.Dedupe {
	d.TTL = lifecycle.GrantBindLease
	d.KeyPrefix += "grant-bind:"
	return d
}
