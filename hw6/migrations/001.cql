CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (product_id text, zone_id text, available_quantity bigint, reserved_quantity bigint, supplier_id text, PRIMARY KEY (product_id, zone_id));
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (zone_id text, product_id text, available_quantity bigint, reserved_quantity bigint, supplier_id text, PRIMARY KEY (zone_id, product_id));
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (product_id text PRIMARY KEY, total_available bigint, total_reserved bigint, version bigint);
CREATE TABLE IF NOT EXISTS warehouse.orders (order_id text PRIMARY KEY, status text, items text, version bigint);
CREATE TABLE IF NOT EXISTS warehouse.event_plans (event_id text PRIMARY KEY, payload text, write_timestamp bigint);
CREATE TABLE IF NOT EXISTS warehouse.processed_events (event_id text PRIMARY KEY, event_type text, outcome text);
