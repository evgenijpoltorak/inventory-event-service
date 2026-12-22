package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	OrdersReservedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "inventory_orders_reserved_total",
		Help: "Total number of successfully reserved orders",
	})

	DuplicateEventsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "inventory_duplicate_events_total",
		Help: "Total number of skipped duplicate events",
	})
)
