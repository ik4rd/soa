package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWarehouse(t *testing.T) {
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 with compose running")
	}
	client := &http.Client{Timeout: 20 * time.Second}
	compose := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("docker", append([]string{"compose"}, args...)...)
		cmd.Dir = "../.."
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("compose %v: %s: %v", args, out, err)
		}
		return string(out)
	}
	query := func(table, where string) []map[string]any {
		t.Helper()
		columns := "*"
		if table == "orders" {
			columns = "status"
		}
		out := compose("exec", "-T", "cassandra-1", "cqlsh", "-e", "CONSISTENCY QUORUM; SELECT JSON "+columns+" FROM warehouse."+table+" WHERE "+where+";")
		var rows []map[string]any
		for line := range strings.SplitSeq(out, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "{") {
				var row map[string]any
				if err := json.Unmarshal([]byte(line), &row); err != nil {
					t.Fatal(err)
				}
				rows = append(rows, row)
			}
		}
		return rows
	}
	wait := func(check func() bool, timeout time.Duration) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if check() {
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatal("condition timed out")
	}
	base := time.Now().UTC()
	prefix := strconv.FormatInt(base.UnixNano(), 36)
	sku, zone, other, order := prefix+"-sku", prefix+"-a", prefix+"-b", prefix+"-order"
	send := func(kind string, second, version int, fields map[string]any) string {
		t.Helper()
		id := fmt.Sprintf("%s-%d", prefix, second)
		fields["event_id"], fields["event_type"], fields["timestamp"] = id, kind, base.Add(time.Duration(second)*time.Second).Format(time.RFC3339Nano)
		if _, ok := fields["product_id"]; !ok {
			fields["product_id"] = sku
		}
		fields["zone_id"] = zone
		body, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Post(fmt.Sprintf("http://localhost:8080/events?version=%d", version), "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 202 {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("publish: %s %s", res.Status, body)
		}
		return id
	}
	handled := func(id string) {
		t.Helper()
		wait(func() bool { return len(query("processed_events", "event_id='"+id+"'")) == 1 }, 90*time.Second)
	}
	stock := func(product, z string, a, r int) map[string]any {
		t.Helper()
		var row map[string]any
		for _, table := range []string{"inventory_by_product_zone", "inventory_by_zone"} {
			rows := query(table, "product_id='"+product+"' AND zone_id='"+z+"'")
			if len(rows) != 1 {
				t.Fatalf("%s: %v", table, rows)
			}
			row = rows[0]
			if row["available_quantity"] != float64(a) || row["reserved_quantity"] != float64(r) {
				t.Fatalf("%s: %v; want %d/%d", table, row, a, r)
			}
		}
		return row
	}
	for i, step := range []struct {
		kind   string
		fields map[string]any
		a, r   int
	}{
		{"PRODUCT_RECEIVED", map[string]any{"quantity": 100}, 100, 0},
		{"PRODUCT_RESERVED", map[string]any{"quantity": 30}, 70, 30},
		{"PRODUCT_MOVED", map[string]any{"quantity": 20, "to_zone_id": other}, 50, 30},
		{"PRODUCT_SHIPPED", map[string]any{"quantity": 10}, 40, 30},
		{"ORDER_CREATED", map[string]any{"order_id": order, "items": []map[string]any{{"product_id": sku, "zone_id": zone, "quantity": 15}}}, 25, 45},
		{"ORDER_COMPLETED", map[string]any{"order_id": order}, 25, 30},
		{"PRODUCT_RELEASED", map[string]any{"quantity": 5}, 30, 25},
		{"INVENTORY_COUNTED", map[string]any{"quantity": 50}, 50, 25},
	} {
		handled(send(step.kind, i+1, 2, step.fields))
		stock(sku, zone, step.a, step.r)
	}
	stock(sku, other, 20, 0)
	if query("inventory_by_product", "product_id='"+sku+"'")[0]["total_available"] != float64(70) {
		t.Fatal("wrong aggregate")
	}
	if query("orders", "order_id='"+order+"'")[0]["status"] != "COMPLETED" {
		t.Fatal("wrong order status")
	}
	t.Log("warehouse cycle: ok")
	send("PRODUCT_RECEIVED", 1, 2, map[string]any{"quantity": 100})
	handled(send("PRODUCT_RECEIVED", 0, 2, map[string]any{"quantity": 50}))
	stock(sku, zone, 50, 25)
	t.Log("duplicate and stale event: ok")
	bad := send("PRODUCT_SHIPPED", 9, 2, map[string]any{"quantity": -5})
	handled(send("PRODUCT_RECEIVED", 10, 2, map[string]any{"quantity": 1}))
	stock(sku, zone, 51, 25)
	// The console exits with status 1 when its timeout expires after reading the topic.
	cmd := exec.Command("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092", "--topic", "warehouse-events-dlq", "--from-beginning", "--timeout-ms", "5000")
	cmd.Dir = "../.."
	dlq, _ := cmd.CombinedOutput()
	if !bytes.Contains(dlq, []byte(bad)) || !bytes.Contains(dlq, []byte("invalid quantity")) {
		t.Fatalf("DLQ: %s", dlq)
	}
	t.Log("DLQ and continuation: ok")
	for version := 1; version <= 2; version++ {
		product := fmt.Sprintf("%s-v%d", prefix, version)
		handled(send("PRODUCT_RECEIVED", 10+version, version, map[string]any{"product_id": product, "quantity": 10, "supplier_id": "SUP-001"}))
		row := stock(product, zone, 10, 0)
		if version == 1 && row["supplier_id"] != nil || version == 2 && row["supplier_id"] != "SUP-001" {
			t.Fatalf("supplier V%d: %v", version, row)
		}
	}
	t.Log("schema evolution: ok")
	compose("stop", "consumer")
	t.Cleanup(func() { compose("start", "consumer", "cassandra-2") })
	wait(func() bool {
		state := compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092", "--group", "warehouse-state-consumer", "--describe", "--state")
		return strings.Contains(state, "Empty") || strings.Contains(state, "Dead")
	}, 60*time.Second)
	compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092", "--group", "warehouse-state-consumer", "--topic", "warehouse-events", "--reset-offsets", "--to-earliest", "--execute")
	var last string
	for i := range 10 {
		last = send("PRODUCT_RECEIVED", 20+i, 2, map[string]any{"quantity": 1})
	}
	wait(func() bool {
		res, err := client.Get("http://localhost:9090/api/v1/alerts")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		var body struct {
			Data struct {
				Alerts []struct {
					Labels map[string]string
					State  string
				}
			}
		}
		if json.NewDecoder(res.Body).Decode(&body) != nil {
			return false
		}
		for _, a := range body.Data.Alerts {
			if a.Labels["alertname"] == "ConsumerLag" && a.State == "firing" {
				return true
			}
		}
		return false
	}, 90*time.Second)
	compose("start", "consumer")
	handled(last)
	stock(sku, zone, 61, 25)
	t.Log("restart, lag and alert: ok")
	compose("stop", "cassandra-2")
	handled(send("PRODUCT_SHIPPED", 40, 2, map[string]any{"quantity": 1}))
	stock(sku, zone, 60, 25)
	res, err := client.Get("http://localhost:8081/health")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	compose("start", "cassandra-2")
	wait(func() bool {
		return strings.Count(compose("exec", "-T", "cassandra-1", "nodetool", "status"), "UN ") == 3
	}, 180*time.Second)
	t.Log("Cassandra failover and recovery: ok")
}
