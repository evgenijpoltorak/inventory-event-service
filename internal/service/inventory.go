package service

import (
	"context"
	"errors"
	"log/slog"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/evgenijpoltorak/inventory-event-service/internal/metrics"
	"github.com/google/uuid"
)

type InventoryRepository interface {
	ReserveOrder(ctx context.Context, cmd domain.ReserveCommand) error
	GetOrder(ctx context.Context, orderID uuid.UUID) (domain.Order, error)
}

type InventoryService struct {
	repo   InventoryRepository
	logger *slog.Logger
}

func NewInventoryService(repo InventoryRepository, logger *slog.Logger) *InventoryService {
	return &InventoryService{
		repo:   repo,
		logger: logger,
	}
}

func (s *InventoryService) ProcessReserve(ctx context.Context, cmd domain.ReserveCommand) error {
	err := s.repo.ReserveOrder(ctx, cmd)
	if err != nil {
		if errors.Is(err, domain.ErrDuplicateEvent) {
			s.logger.Info("duplicate event skipped", slog.String("event_id", cmd.EventID.String()))
			metrics.DuplicateEventsTotal.Inc()
			return nil // Идемпотентность: повторное сообщение не считается ошибкой
		}
		return err
	}

	s.logger.Info("order reserved successfully",
		slog.String("order_id", cmd.OrderID.String()),
		slog.String("event_id", cmd.EventID.String()),
	)
	metrics.OrdersReservedTotal.Inc()
	return nil
}

func (s *InventoryService) GetOrder(ctx context.Context, orderID uuid.UUID) (domain.Order, error) {
	return s.repo.GetOrder(ctx, orderID)
}
