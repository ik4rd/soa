package warehouse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

type Store struct{ DB *gocql.Session }

const offsetEpoch int64 = 1_700_000_000_000_000

var errWrite = errors.New("cassandra write")

func OpenStore() (*Store, error) {
	c := gocql.NewCluster(strings.Split(Env("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3"), ",")...)
	c.Consistency = gocql.Quorum
	c.Timeout = 10 * time.Second
	c.ConnectTimeout = 10 * time.Second
	c.SerialConsistency = gocql.Serial
	db, err := c.CreateSession()
	if err != nil {
		return nil, err
	}
	return &Store{db}, nil
}

func (s *Store) Migrate() error {
	data, err := os.ReadFile("migrations/001.cql")
	if err != nil {
		return err
	}
	for _, q := range strings.Split(string(data), ";") {
		if strings.TrimSpace(q) != "" {
			if err := s.DB.Query(q).Exec(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) Plan(ctx context.Context, e Event) (Plan, error) {
	p := Plan{Outcome: "applied"}
	stocks := map[string]map[string]Stock{}
	changed := map[[2]string]bool{}
	versions := map[string]int64{}
	load := func(product string) error {
		if _, ok := stocks[product]; ok {
			return nil
		}
		rows := map[string]Stock{}
		iter := s.DB.Query("SELECT zone_id, available_quantity, reserved_quantity, supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id=?", product).WithContext(ctx).Iter()
		var zone string
		var a, r int64
		var supplier *string
		for iter.Scan(&zone, &a, &r, &supplier) {
			rows[zone] = Stock{product, zone, a, r, supplier}
		}
		if err := iter.Close(); err != nil {
			return err
		}
		var version int64
		err := s.DB.Query("SELECT version FROM warehouse.inventory_by_product WHERE product_id=?", product).WithContext(ctx).Scan(&version)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			return err
		}
		stocks[product], versions[product] = rows, version
		return nil
	}
	items := []Item{{e.Product, e.Zone, e.Quantity}}
	kind := e.Type
	var order Order
	if strings.HasPrefix(kind, "ORDER_") {
		order.ID = e.Order
		var raw string
		err := s.DB.Query("SELECT status, items, version FROM warehouse.orders WHERE order_id=?", e.Order).WithContext(ctx).Scan(&order.Status, &raw, &order.Version)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			return p, err
		}
		if raw != "" {
			if err := json.Unmarshal([]byte(raw), &order.Items); err != nil {
				return p, err
			}
		}
		if e.Timestamp.UnixMilli() <= order.Version {
			return Plan{Outcome: "stale"}, nil
		}
		if kind == "ORDER_CREATED" {
			if order.Status != "" {
				return p, invalid("order already exists")
			}
			order.Items, order.Status = e.Items, "CREATED"
			kind = "PRODUCT_RESERVED"
		} else {
			if order.Status != "CREATED" {
				return p, invalid("order is not CREATED")
			}
			order.Status = "COMPLETED"
		}
		items = order.Items
	}
	for _, i := range items {
		if err := load(i.Product); err != nil {
			return p, err
		}
		if e.Timestamp.UnixMilli() <= versions[i.Product] {
			return Plan{Outcome: "stale"}, nil
		}
	}
	apply := func(i Item, op string) error {
		old := stocks[i.Product][i.Zone]
		old.Product, old.Zone = i.Product, i.Zone
		next, err := transition(old, op, i.Quantity)
		if err != nil {
			return invalid(err.Error())
		}
		if e.Type == "PRODUCT_RECEIVED" {
			next.Supplier = e.Supplier
		}
		stocks[i.Product][i.Zone] = next
		changed[[2]string{i.Product, i.Zone}] = true
		return nil
	}
	for _, i := range items {
		if kind == "PRODUCT_MOVED" {
			if err := apply(i, "PRODUCT_SHIPPED"); err != nil {
				return p, err
			}
			i.Zone = e.Destination
			if err := apply(i, "PRODUCT_RECEIVED"); err != nil {
				return p, err
			}
		} else if err := apply(i, kind); err != nil {
			return p, err
		}
	}
	for product, rows := range stocks {
		var a, r int64
		for _, row := range rows {
			if a > 1<<50-row.Available || r > 1<<50-row.Reserved {
				return p, invalid("product total exceeds quantity limit")
			}
			a += row.Available
			r += row.Reserved
			if !changed[[2]string{product, row.Zone}] {
				continue
			}
			var supplier any
			if row.Supplier != nil {
				supplier = *row.Supplier
			}
			for _, table := range []string{"inventory_by_product_zone", "inventory_by_zone"} {
				p.Changes = append(p.Changes, Change{"INSERT INTO warehouse." + table + " (product_id, zone_id, available_quantity, reserved_quantity, supplier_id) VALUES (?, ?, ?, ?, ?)", []any{product, row.Zone, row.Available, row.Reserved, supplier}})
			}
		}
		p.Changes = append(p.Changes, Change{"INSERT INTO warehouse.inventory_by_product (product_id, total_available, total_reserved, version) VALUES (?, ?, ?, ?)", []any{product, a, r, e.Timestamp.UnixMilli()}})
	}
	if order.ID != "" {
		p.Changes = append(p.Changes, Change{"INSERT INTO warehouse.orders (order_id, status, items, version) VALUES (?, ?, ?, ?)", []any{order.ID, order.Status, encode(order.Items), e.Timestamp.UnixMilli()}})
	}
	return p, nil
}

type invalid string

func (e invalid) Error() string { return string(e) }

func (s *Store) Apply(ctx context.Context, e Event, offset int64) (string, error) {
	var raw string
	var stamp int64
	err := s.DB.Query("SELECT payload, write_timestamp FROM warehouse.event_plans WHERE event_id=?", e.ID).WithContext(ctx).Scan(&raw, &stamp)
	if errors.Is(err, gocql.ErrNotFound) {
		p, err := s.Plan(ctx, e)
		if err != nil {
			return "", err
		}
		raw, stamp = encode(p), offsetEpoch+offset
		previous := map[string]any{}
		applied, err := s.DB.Query("INSERT INTO warehouse.event_plans (event_id, payload, write_timestamp) VALUES (?, ?, ?) IF NOT EXISTS", e.ID, raw, stamp).WithContext(ctx).MapScanCAS(previous)
		if err != nil {
			return "", fmt.Errorf("%w: %w", errWrite, err)
		}
		if !applied {
			raw = previous["payload"].(string)
			stamp = previous["write_timestamp"].(int64)
		}
	} else if err != nil {
		return "", err
	}
	if stamp != offsetEpoch+offset {
		return "duplicate", nil
	}
	var p Plan
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&p); err != nil {
		return "", err
	}
	batch := s.DB.NewBatch(gocql.LoggedBatch).WithContext(ctx)
	batch.SetConsistency(gocql.Quorum)
	batch.WithTimestamp(stamp)
	for _, change := range p.Changes {
		for i, arg := range change.Args {
			if n, ok := arg.(json.Number); ok {
				v, err := n.Int64()
				if err != nil {
					return "", err
				}
				change.Args[i] = v
			}
		}
		batch.Query(change.Query, change.Args...)
	}
	batch.Query("INSERT INTO warehouse.processed_events (event_id, event_type, outcome) VALUES (?, ?, ?)", e.ID, e.Type, p.Outcome)
	if err := s.DB.ExecuteBatch(batch); err != nil {
		return "", fmt.Errorf("%w: %w", errWrite, err)
	}
	return p.Outcome, nil
}
