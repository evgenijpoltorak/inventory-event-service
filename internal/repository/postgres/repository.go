package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// ReserveOrder выполняет идемпотентное резервирование остатков и запись в Outbox в одной транзакции.
func (r *Repository) ReserveOrder(ctx context.Context, cmd domain.ReserveCommand) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// 1. Проверка идемпотентности: если событие уже обработано, выходим
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id, topic)
		VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING
	`, cmd.EventID, "inventory.commands")
	if err != nil {
		return fmt.Errorf("insert processed event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrDuplicateEvent
	}

	// 2. Блокируем и списываем остатки по каждому товару (FOR UPDATE защищает от гонок)
	for _, item := range cmd.Items {
		var available int
		err := tx.QueryRow(ctx, `
			SELECT available_qty FROM products WHERE sku = $1 FOR UPDATE
		`, item.SKU).Scan(&available)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", domain.ErrProductNotFound, item.SKU)
			}
			return fmt.Errorf("select product %s: %w", item.SKU, err)
		}

		if available < item.Qty {
			return fmt.Errorf("%w: sku=%s available=%d requested=%d", domain.ErrInsufficientStock, item.SKU, available, item.Qty)
		}

		_, err = tx.Exec(ctx, `
			UPDATE products
			SET available_qty = available_qty - $1,
			    reserved_qty = reserved_qty + $1,
			    updated_at = NOW()
			WHERE sku = $2
		`, item.Qty, item.SKU)
		if err != nil {
			return fmt.Errorf("update stock %s: %w", item.SKU, err)
		}
	}

	// 3. Сохраняем заказ
	itemsJSON, err := json.Marshal(cmd.Items)
	if err != nil {
		return fmt.Errorf("marshal items: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO orders (id, status, items)
		VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()
	`, cmd.OrderID, "RESERVED", itemsJSON)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	// 4. Пишем событие в Transactional Outbox для гарантированной отправки в Kafka
	outboxEventID := uuid.New()
	payload, err := json.Marshal(map[string]any{
		"event_id":   outboxEventID,
		"order_id":   cmd.OrderID,
		"status":     "RESERVED",
		"created_at": time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (event_id, topic, payload)
		VALUES ($1, $2, $3)
	`, outboxEventID, "inventory.events", payload)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return tx.Commit(ctx)
}

// GetOrder возвращает заказ по ID.
func (r *Repository) GetOrder(ctx context.Context, orderID uuid.UUID) (domain.Order, error) {
	var order domain.Order
	var itemsRaw []byte

	err := r.pool.QueryRow(ctx, `
		SELECT id, status, items, created_at FROM orders WHERE id = $1
	`, orderID).Scan(&order.ID, &order.Status, &itemsRaw, &order.CreatedAt)
	if err != nil {
		return domain.Order{}, err
	}

	if err := json.Unmarshal(itemsRaw, &order.Items); err != nil {
		return domain.Order{}, fmt.Errorf("unmarshal order items: %w", err)
	}
	return order, nil
}

// FetchPendingOutbox читает пачку неотправленных событий из outbox.
func (r *Repository) FetchPendingOutbox(ctx context.Context, limit int) ([]domain.OutboxEvent, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, event_id, topic, payload
		FROM outbox_events
		WHERE status = 'pending'
		ORDER BY id ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []domain.OutboxEvent
	for rows.Next() {
		var ev domain.OutboxEvent
		if err := rows.Scan(&ev.ID, &ev.EventID, &ev.Topic, &ev.Payload); err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

// MarkOutboxSent помечает событие как отправленное.
func (r *Repository) MarkOutboxSent(ctx context.Context, id int64) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE outbox_events SET status = 'sent', sent_at = NOW() WHERE id = $1
	`, id)
	return err
}
