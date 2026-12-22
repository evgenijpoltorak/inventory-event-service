package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/segmentio/kafka-go"
)

type OutboxStorage interface {
	FetchPendingOutbox(ctx context.Context, limit int) ([]domain.OutboxEvent, error)
	MarkOutboxSent(ctx context.Context, id int64) error
}

type OutboxWorker struct {
	storage  OutboxStorage
	writer   *kafka.Writer
	interval time.Duration
	logger   *slog.Logger
}

func NewOutboxWorker(storage OutboxStorage, brokers []string, interval time.Duration, logger *slog.Logger) *OutboxWorker {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Balancer: &kafka.LeastBytes{},
	}
	return &OutboxWorker{
		storage:  storage,
		writer:   writer,
		interval: interval,
		logger:   logger,
	}
}

func (w *OutboxWorker) Run(ctx context.Context) error {
	defer w.writer.Close()
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			w.flush(ctx)
		}
	}
}

func (w *OutboxWorker) flush(ctx context.Context) {
	events, err := w.storage.FetchPendingOutbox(ctx, 50)
	if err != nil {
		w.logger.Error("fetch outbox events failed", slog.Any("err", err))
		return
	}

	for _, ev := range events {
		err := w.writer.WriteMessages(ctx, kafka.Message{
			Topic: ev.Topic,
			Key:   []byte(ev.EventID.String()),
			Value: ev.Payload,
		})
		if err != nil {
			w.logger.Error("publish outbox event failed", slog.Int64("id", ev.ID), slog.Any("err", err))
			return
		}
		if err := w.storage.MarkOutboxSent(ctx, ev.ID); err != nil {
			w.logger.Error("mark outbox sent failed", slog.Int64("id", ev.ID), slog.Any("err", err))
			return
		}
	}
}
