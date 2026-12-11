package warehouse

import (
	"os"
	"testing"
	"time"

	"github.com/linkedin/goavro/v2"
)

func TestStockCycle(t *testing.T) {
	s := Stock{Product: "sku", Zone: "a"}
	for _, step := range []struct {
		kind                          string
		quantity, available, reserved int64
	}{
		{"PRODUCT_RECEIVED", 100, 100, 0}, {"PRODUCT_RESERVED", 30, 70, 30},
		{"PRODUCT_SHIPPED", 20, 50, 30}, {"PRODUCT_RELEASED", 10, 60, 20},
		{"ORDER_COMPLETED", 15, 60, 5}, {"INVENTORY_COUNTED", 0, 0, 5},
	} {
		var err error
		s, err = transition(s, step.kind, step.quantity)
		if err != nil || s.Available != step.available || s.Reserved != step.reserved {
			t.Fatalf("%s: %+v, %v", step.kind, s, err)
		}
	}
	if _, err := transition(s, "PRODUCT_SHIPPED", 1); err == nil {
		t.Fatal("negative stock accepted")
	}
	if _, err := transition(s, "PRODUCT_RECEIVED", 1<<62); err == nil {
		t.Fatal("overflow accepted")
	}
}

func TestAvroVersions(t *testing.T) {
	s := &Schemas{IDs: [2]int{1, 2}, codecs: map[int]*goavro.Codec{}}
	for v := 1; v <= 2; v++ {
		path := "../../schemas/event-v1.avsc"
		if v == 2 {
			path = "../../schemas/event-v2.avsc"
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		s.codecs[v], err = goavro.NewCodec(string(raw))
		if err != nil {
			t.Fatal(err)
		}
	}
	supplier := "SUP-001"
	event := Event{ID: "id", Type: "PRODUCT_RECEIVED", Timestamp: time.Now().UTC().Truncate(time.Millisecond), Product: "sku", Zone: "a", Quantity: 100, Supplier: &supplier, Items: []Item{{"sku", "a", 15}}}
	for version := 1; version <= 2; version++ {
		wire, err := s.Encode(event, version)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.Decode(wire)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != event.ID || got.Quantity != 100 || len(got.Items) != 1 || got.Items[0].Quantity != 15 {
			t.Fatalf("roundtrip: %+v", got)
		}
		if version == 1 && got.Supplier != nil || version == 2 && (got.Supplier == nil || *got.Supplier != supplier) {
			t.Fatalf("supplier V%d: %v", version, got.Supplier)
		}
	}
	if _, err := s.Decode([]byte("invalid")); err == nil {
		t.Fatal("invalid frame accepted")
	}
	event.Quantity = -5
	if event.Validate() == nil {
		t.Fatal("negative quantity accepted")
	}
}
