package http

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/evgenijpoltorak/inventory-event-service/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type InventoryUseCase interface {
	ProcessReserve(ctx context.Context, cmd domain.ReserveCommand) error
	GetOrder(ctx context.Context, orderID uuid.UUID) (domain.Order, error)
}

type Handler struct {
	uc InventoryUseCase
}

func NewHandler(uc InventoryUseCase) *Handler {
	return &Handler{uc: uc}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("POST /api/v1/orders/reserve", h.reserveOrder)
	mux.HandleFunc("GET /api/v1/orders/{id}", h.getOrder)
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) reserveOrder(w http.ResponseWriter, r *http.Request) {
	var cmd domain.ReserveCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if cmd.OrderID == uuid.Nil || len(cmd.Items) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "order_id and items are required"})
		return
	}
	if cmd.EventID == uuid.Nil {
		cmd.EventID = uuid.New()
	}

	err := h.uc.ProcessReserve(r.Context(), cmd)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrInsufficientStock):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrProductNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"order_id": cmd.OrderID,
		"event_id": cmd.EventID,
		"status":   "RESERVED",
	})
}

func (h *Handler) getOrder(w http.ResponseWriter, r *http.Request) {
	orderID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid order id"})
		return
	}

	order, err := h.uc.GetOrder(r.Context(), orderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "order not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}

	writeJSON(w, http.StatusOK, order)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
