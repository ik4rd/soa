package warehouse

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gocql/gocql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

const Topic = "warehouse-events"
const Group = "warehouse-state-consumer"

var processed = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "events_processed_total", Help: "Successfully handled events"}, []string{"event_type"})
var duration = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "event_processing_duration_seconds", Help: "Event processing time"})
var writeErrors = prometheus.NewCounter(prometheus.CounterOpts{Name: "cassandra_write_errors_total", Help: "Failed Cassandra writes"})
var lag = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "consumer_lag", Help: "Latest minus committed offset"}, []string{"partition"})

func Writer(topic string) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(Env("KAFKA_BROKERS", "kafka:9092")), Topic: topic, RequiredAcks: kafka.RequireAll, Balancer: &kafka.Hash{}, WriteTimeout: 10 * time.Second}
}

func Serve(ctx context.Context, addr string, handler http.Handler) error {
	server := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func Producer(ctx context.Context, schemas *Schemas) error {
	w := Writer(Topic)
	defer w.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", func(rw http.ResponseWriter, r *http.Request) {
		var e Event
		decoder := json.NewDecoder(http.MaxBytesReader(rw, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&e); err != nil {
			http.Error(rw, err.Error(), 400)
			return
		}
		if e.Timestamp.IsZero() {
			e.Timestamp = time.Now().UTC()
		}
		version := 2
		if value := r.URL.Query().Get("version"); value != "" {
			var err error
			version, err = strconv.Atoi(value)
			if err != nil {
				http.Error(rw, "invalid schema version", 400)
				return
			}
		}
		data, err := schemas.Encode(e, version)
		if err != nil {
			http.Error(rw, err.Error(), 400)
			return
		}
		if err := w.WriteMessages(r.Context(), kafka.Message{Key: []byte("warehouse"), Value: data}); err != nil {
			http.Error(rw, err.Error(), 503)
			return
		}
		rw.WriteHeader(http.StatusAccepted)
	})
	return Serve(ctx, ":8080", mux)
}

func Consumer(ctx context.Context, schemas *Schemas, store *Store) error {
	conn, err := kafka.DialContext(ctx, "tcp", Env("KAFKA_BROKERS", "kafka:9092"))
	if err != nil {
		return err
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	partitions, err := conn.ReadPartitions(Topic)
	_ = conn.Close()
	if err != nil {
		return err
	}
	if len(partitions) != 1 {
		return fmt.Errorf("%s must have exactly one partition", Topic)
	}
	prometheus.MustRegister(processed, duration, writeErrors)
	startLag(ctx)
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{Env("KAFKA_BROKERS", "kafka:9092")}, Topic: Topic, GroupID: Group, CommitInterval: 0, StartOffset: kafka.FirstOffset, MaxBytes: 1 << 20})
	defer reader.Close()
	dlq := Writer(Topic + "-dlq")
	defer dlq.Close()
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		conn, err := kafka.DialContext(check, "tcp", Env("KAFKA_BROKERS", "kafka:9092"))
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			_, err = conn.ReadPartitions(Topic)
			_ = conn.Close()
		}
		var product string
		if err == nil {
			err = store.DB.Query("SELECT product_id FROM warehouse.inventory_by_product WHERE product_id=?", "health-probe").WithContext(check).Scan(&product)
			if errors.Is(err, gocql.ErrNotFound) {
				err = nil
			}
		}
		if err != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- Serve(ctx, ":8081", mux) }()
	for ctx.Err() == nil {
		select {
		case err := <-serverErrors:
			return err
		default:
		}
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			slog.Error("fetch", "error", err)
			pause(ctx)
			continue
		}
		start := time.Now()
		e, eventErr := schemas.Decode(msg.Value)
		if eventErr == nil {
			eventErr = e.Validate()
		}
		outcome := "dlq"
		for ctx.Err() == nil {
			if eventErr == nil {
				outcome, err = store.Apply(ctx, e, msg.Offset)
				var validation invalid
				if errors.As(err, &validation) {
					eventErr = err
				} else if err != nil {
					if errors.Is(err, errWrite) {
						writeErrors.Inc()
					}
					slog.Error("cassandra", "error", err)
					pause(ctx)
					continue
				}
			}
			if eventErr != nil {
				entry := map[string]any{"original_event": json.RawMessage(encode(e)), "original_bytes": base64.StdEncoding.EncodeToString(msg.Value), "error_reason": eventErr.Error(), "error_code": "VALIDATION_ERROR", "failed_at": time.Now().UTC(), "kafka_metadata": map[string]any{"topic": msg.Topic, "partition": msg.Partition, "offset": msg.Offset}}
				err = dlq.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: []byte(encode(entry))})
				if err != nil {
					slog.Error("dlq", "error", err)
					pause(ctx)
					continue
				}
			}
			break
		}
		if ctx.Err() != nil {
			break
		}
		for {
			err = reader.CommitMessages(ctx, msg)
			if err == nil || ctx.Err() != nil {
				break
			}
			slog.Error("commit", "error", err)
			pause(ctx)
		}
		if eventErr == nil {
			processed.WithLabelValues(e.Type).Inc()
		}
		duration.Observe(time.Since(start).Seconds())
		slog.Info("event", "event_id", e.ID, "event_type", e.Type, "offset", msg.Offset, "partition", msg.Partition, "outcome", outcome)
	}
	return nil
}

func pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}

func startLag(ctx context.Context) {
	prometheus.MustRegister(lag)
	client := &kafka.Client{Addr: kafka.TCP(Env("KAFKA_BROKERS", "kafka:9092")), Timeout: 5 * time.Second}
	go func() {
		for ctx.Err() == nil {
			offsets, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{Topic: {{Partition: 0, Timestamp: kafka.LastOffset}}}})
			committed, commitErr := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: Group, Topics: map[string][]int{Topic: {0}}})
			if err == nil && commitErr == nil && committed.Error == nil {
				for _, end := range offsets.Topics[Topic] {
					for _, current := range committed.Topics[Topic] {
						if end.Partition == current.Partition && end.Error == nil && current.Error == nil {
							value := end.LastOffset - max(current.CommittedOffset, 0)
							lag.WithLabelValues(fmt.Sprint(end.Partition)).Set(float64(max(value, 0)))
						}
					}
				}
			} else {
				lag.Reset()
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
}

func Monitor(ctx context.Context) error {
	startLag(ctx)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	return Serve(ctx, ":8082", mux)
}
