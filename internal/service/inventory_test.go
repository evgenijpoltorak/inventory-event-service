package service

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/google/uuid"
)

type mockRepo struct {
	reserveErr error
	calls      int
}

func (m *mockRepo) ReserveOrder(_ context.Context, _ domain.ReserveCommand) error {
	m.calls++
	return m.reserveErr
}

func (m *mockRepo) GetOrder(_ context.Context, id uuid.UUID) (domain.Order, error) {
	return domain.Order{ID: id, Status: "RESERVED"}, nil
}

func TestProcessReserve(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("success", func(t *testing.T) {
		repo := &mockRepo{}
		svc := NewInventoryService(repo, logger)

		err := svc.ProcessReserve(context.Background(), domain.ReserveCommand{
			EventID: uuid.New(),
			OrderID: uuid.New(),
			Items:   []domain.OrderItem{{SKU: "SKU-1001", Qty: 2}},
		})
		if err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}
		if repo.calls != 1 {
			t.Fatalf("expected 1 call, got %d", repo.calls)
		}
	})

	t.Run("duplicate event is idempotent", func(t *testing.T) {
		repo := &mockRepo{reserveErr: domain.ErrDuplicateEvent}
		svc := NewInventoryService(repo, logger)

		err := svc.ProcessReserve(context.Background(), domain.ReserveCommand{
			EventID: uuid.New(),
			OrderID: uuid.New(),
		})
		if err != nil {
			t.Fatalf("expected nil error on duplicate, got %v", err)
		}
	})

	t.Run("insufficient stock returns error", func(t *testing.T) {
		repo := &mockRepo{reserveErr: domain.ErrInsufficientStock}
		svc := NewInventoryService(repo, logger)

		err := svc.ProcessReserve(context.Background(), domain.ReserveCommand{
			EventID: uuid.New(),
			OrderID: uuid.New(),
		})
		if err == nil {
			t.Fatal("expected error on insufficient stock, got nil")
		}
	})
}
