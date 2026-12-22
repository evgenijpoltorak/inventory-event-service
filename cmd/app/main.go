package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/evgenijpoltorak/inventory-event-service/internal/config"
	"github.com/evgenijpoltorak/inventory-event-service/internal/repository/postgres"
	"github.com/evgenijpoltorak/inventory-event-service/internal/service"
	httptransport "github.com/evgenijpoltorak/inventory-event-service/internal/transport/http"
	"github.com/evgenijpoltorak/inventory-event-service/internal/transport/kafka"
	"github.com/evgenijpoltorak/inventory-event-service/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/errgroup"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		logger.Error("failed to connect to postgres", slog.Any("err", err))
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("postgres ping failed", slog.Any("err", err))
		os.Exit(1)
	}

	repo := postgres.NewRepository(pool)
	svc := service.NewInventoryService(repo, logger)
	brokers := strings.Split(cfg.KafkaBrokers, ",")

	mux := http.NewServeMux()
	httpHandler := httptransport.NewHandler(svc)
	httpHandler.RegisterRoutes(mux)
	mux.Handle("GET /metrics", promhttp.Handler())

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	consumer := kafka.NewConsumer(brokers, cfg.KafkaInputTopic, cfg.KafkaGroupID, svc, logger)
	outboxWorker := worker.NewOutboxWorker(repo, brokers, cfg.OutboxInterval, logger)

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		logger.Info("http server started", slog.String("addr", cfg.HTTPAddr))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	g.Go(func() error {
		return consumer.Run(gCtx)
	})

	g.Go(func() error {
		return outboxWorker.Run(gCtx)
	})

	g.Go(func() error {
		<-gCtx.Done()
		logger.Info("shutting down gracefully...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	})

	if err := g.Wait(); err != nil {
		logger.Error("service stopped with error", slog.Any("err", err))
		os.Exit(1)
	}
	logger.Info("service stopped cleanly")
}
