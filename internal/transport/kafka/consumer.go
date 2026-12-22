package kafka

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/segmentio/kafka-go"
)

type ReserveProcessor interface {
	ProcessReserve(ctx context.Context, cmd domain.ReserveCommand) error
}

type Consumer struct {
	reader    *kafka.Reader
	processor ReserveProcessor
	logger    *slog.Logger
}

func NewConsumer(brokers []string, topic, groupID string, processor ReserveProcessor, logger *slog.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		CommitInterval: 0, // Отключаем автокоммит для ручной фиксации смещений
	})
	return &Consumer{
		reader:    reader,
		processor: processor,
		logger:    logger,
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.reader.Close()
	c.logger.Info("kafka consumer started", slog.String("topic", c.reader.Config().Topic))

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.Error("fetch kafka message failed", slog.Any("err", err))
			continue
		}

		var cmd domain.ReserveCommand
		if err := json.Unmarshal(msg.Value, &cmd); err != nil {
			c.logger.Error("invalid message payload, skipping", slog.Any("err", err))
			_ = c.reader.CommitMessages(ctx, msg)
			continue
		}

		if err := c.processor.ProcessReserve(ctx, cmd); err != nil {
			c.logger.Error("failed to process command", slog.Any("err", err))
			continue // Не коммитим offset при временной ошибке БД
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit offset failed", slog.Any("err", err))
		}
	}
}
