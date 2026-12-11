package warehouse

import (
	"encoding/json"
	"fmt"
	"time"
)

type Item struct {
	Product  string `json:"product_id"`
	Zone     string `json:"zone_id"`
	Quantity int64  `json:"quantity"`
}

type Event struct {
	ID          string    `json:"event_id"`
	Type        string    `json:"event_type"`
	Timestamp   time.Time `json:"timestamp"`
	Product     string    `json:"product_id"`
	Zone        string    `json:"zone_id"`
	Destination string    `json:"to_zone_id"`
	Quantity    int64     `json:"quantity"`
	Order       string    `json:"order_id"`
	Items       []Item    `json:"items"`
	Supplier    *string   `json:"supplier_id,omitempty"`
}

type Stock struct {
	Product   string
	Zone      string
	Available int64
	Reserved  int64
	Supplier  *string
}

type Order struct {
	ID      string
	Status  string
	Items   []Item
	Version int64
}

type Change struct {
	Query string
	Args  []any
}

type Plan struct {
	Changes []Change
	Outcome string
}

func (e Event) Validate() error {
	for _, id := range []string{e.ID, e.Product, e.Zone, e.Destination, e.Order} {
		if len(id) > 128 {
			return fmt.Errorf("identifier exceeds 128 bytes")
		}
	}
	if e.Supplier != nil && len(*e.Supplier) > 128 {
		return fmt.Errorf("supplier_id exceeds 128 bytes")
	}
	if len(e.Items) > 16 || e.Quantity > 1<<50 {
		return fmt.Errorf("event exceeds operation limits")
	}
	if e.ID == "" || e.Timestamp.IsZero() || e.Timestamp.UnixMilli() <= 0 {
		return fmt.Errorf("event_id and positive timestamp required")
	}
	switch e.Type {
	case "ORDER_CREATED":
		if e.Order == "" || len(e.Items) == 0 {
			return fmt.Errorf("order_id and items required")
		}
		for _, i := range e.Items {
			if i.Product == "" || i.Zone == "" || len(i.Product) > 128 || len(i.Zone) > 128 || i.Quantity <= 0 || i.Quantity > 1<<50 {
				return fmt.Errorf("invalid order item")
			}
		}
	case "ORDER_COMPLETED":
		if e.Order == "" {
			return fmt.Errorf("order_id required")
		}
	case "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED", "PRODUCT_MOVED", "INVENTORY_COUNTED":
		if e.Product == "" || e.Zone == "" {
			return fmt.Errorf("product_id and zone_id required")
		}
		if e.Quantity < 0 || (e.Quantity == 0 && e.Type != "INVENTORY_COUNTED") {
			return fmt.Errorf("invalid quantity: %d", e.Quantity)
		}
		if e.Type == "PRODUCT_MOVED" && (e.Destination == "" || e.Destination == e.Zone) {
			return fmt.Errorf("distinct destination required")
		}
	default:
		return fmt.Errorf("unknown event_type: %s", e.Type)
	}
	return nil
}

func transition(s Stock, kind string, quantity int64) (Stock, error) {
	switch kind {
	case "PRODUCT_RECEIVED":
		s.Available += quantity
	case "PRODUCT_SHIPPED":
		s.Available -= quantity
	case "PRODUCT_RESERVED":
		s.Available -= quantity
		s.Reserved += quantity
	case "PRODUCT_RELEASED":
		s.Reserved -= quantity
		s.Available += quantity
	case "INVENTORY_COUNTED":
		s.Available = quantity
	case "ORDER_COMPLETED":
		s.Reserved -= quantity
	}
	if s.Available < 0 || s.Reserved < 0 || s.Available > 1<<50 || s.Reserved > 1<<50 {
		return s, fmt.Errorf("invalid resulting stock for %s/%s", s.Product, s.Zone)
	}
	return s, nil
}

func encode(v any) string { b, _ := json.Marshal(v); return string(b) }
