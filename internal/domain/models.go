package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrInsufficientStock = errors.New("insufficient stock")
	ErrProductNotFound   = errors.New("product not found")
	ErrDuplicateEvent    = errors.New("event already processed")
)

type OrderItem struct {
	SKU string `json:"sku"`
	Qty int    `json:"qty"`
}

type Order struct {
	ID        uuid.UUID   `json:"id"`
	Status    string      `json:"status"`
	Items     []OrderItem `json:"items"`
	CreatedAt time.Time   `json:"created_at"`
}

type ReserveCommand struct {
	EventID uuid.UUID   `json:"event_id"`
	OrderID uuid.UUID   `json:"order_id"`
	Items   []OrderItem `json:"items"`
}

type OutboxEvent struct {
	ID      int64
	EventID uuid.UUID
	Topic   string
	Payload []byte
}
