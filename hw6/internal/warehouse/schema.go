package warehouse

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/linkedin/goavro/v2"
)

type Schemas struct {
	codecs map[int]*goavro.Codec
	IDs    [2]int
	client *http.Client
}

func Env(key, fallback string) string {
	if s := os.Getenv(key); s != "" {
		return s
	}
	return fallback
}

func (s *Schemas) request(ctx context.Context, method, path string, body any, result any) error {
	req, err := http.NewRequestWithContext(ctx, method, Env("SCHEMA_REGISTRY", "http://schema-registry:8081")+path, bytes.NewBufferString(encode(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	res, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return fmt.Errorf("registry: %s %s", res.Status, b)
	}
	return json.NewDecoder(res.Body).Decode(result)
}

func OpenSchemas(ctx context.Context) (*Schemas, error) {
	s := &Schemas{codecs: map[int]*goavro.Codec{}, client: &http.Client{Timeout: 10 * time.Second}}
	var result any
	if err := s.request(ctx, "PUT", "/config/warehouse-events-value", map[string]string{"compatibility": "BACKWARD"}, &result); err != nil {
		return nil, err
	}
	for i := range 2 {
		schema, err := os.ReadFile(fmt.Sprintf("schemas/event-v%d.avsc", i+1))
		if err != nil {
			return nil, err
		}
		var response struct {
			ID int `json:"id"`
		}
		if err := s.request(ctx, "POST", "/subjects/warehouse-events-value/versions", map[string]string{"schema": string(schema)}, &response); err != nil {
			return nil, err
		}
		codec, err := goavro.NewCodec(string(schema))
		if err != nil {
			return nil, err
		}
		s.IDs[i], s.codecs[response.ID] = response.ID, codec
	}
	return s, nil
}

func (s *Schemas) Encode(e Event, version int) ([]byte, error) {
	if version < 1 || version > 2 {
		return nil, fmt.Errorf("schema version must be 1 or 2")
	}
	var native map[string]any
	if err := json.Unmarshal([]byte(encode(e)), &native); err != nil {
		return nil, err
	}
	native["quantity"] = e.Quantity
	if native["items"] == nil {
		native["items"] = []any{}
	}
	if version == 2 {
		native["supplier_id"] = nil
		if e.Supplier != nil {
			native["supplier_id"] = goavro.Union("string", *e.Supplier)
		}
	} else {
		delete(native, "supplier_id")
	}
	wire := make([]byte, 5)
	binary.BigEndian.PutUint32(wire[1:], uint32(s.IDs[version-1]))
	return s.codecs[s.IDs[version-1]].BinaryFromNative(wire, native)
}

func (s *Schemas) Decode(wire []byte) (Event, error) {
	var e Event
	if len(wire) < 5 || wire[0] != 0 {
		return e, fmt.Errorf("invalid Confluent Avro frame")
	}
	id := int(binary.BigEndian.Uint32(wire[1:5]))
	codec, ok := s.codecs[id]
	if !ok {
		return e, fmt.Errorf("unsupported schema id: %d", id)
	}
	value, rest, err := codec.NativeFromBinary(wire[5:])
	if err != nil {
		return e, err
	}
	if len(rest) != 0 {
		return e, fmt.Errorf("trailing Avro data")
	}
	fields := value.(map[string]any)
	if id == s.IDs[0] {
		fields["supplier_id"] = nil
	} else if supplier, ok := fields["supplier_id"].(map[string]any); ok {
		fields["supplier_id"] = supplier["string"]
	}
	err = json.Unmarshal([]byte(encode(fields)), &e)
	return e, err
}
