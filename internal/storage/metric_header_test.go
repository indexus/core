package storage

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

func TestMetricHeaderMatchesCanonicalRecords(t *testing.T) {
	typ := reflect.TypeOf(Record{})
	if typ.Field(typ.NumField()-1).Name != "Payload" {
		t.Fatal("opaque Payload must stay last in the canonical record")
	}
	for _, payload := range []json.RawMessage{nil, json.RawMessage(`null`), json.RawMessage(`{"ID":"wrong","Metrics":[999],"Deleted":false}`), json.RawMessage(`"text,\"Payload\": escaped"`)} {
		for _, deleted := range []bool{false, true} {
			in := Record{Collection: "Demo000000000000", Location: "aa", ID: `id,"Payload":[0]`, Metrics: []float64{-2, 3.5}, Deleted: deleted, Payload: payload}
			raw, err := json.Marshal(in)
			if err != nil {
				t.Fatal(err)
			}
			var got, want RecordMetrics
			if err = json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			if err = unmarshalRecordMetrics(raw, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("header changed metrics: %+v != %+v", got, want)
			}
		}
	}
	for _, raw := range [][]byte{nil, []byte(`{"Metrics":[oops],"Payload":{}}`), []byte(`{"ID":"bad"`)} {
		if unmarshalRecordMetrics(raw, &RecordMetrics{}) == nil {
			t.Fatalf("invalid header accepted: %s", raw)
		}
	}
}

func BenchmarkRecordMetricsOpaqueProjection(b *testing.B) {
	raw, err := json.Marshal(Record{Collection: "Demo000000000000", Location: "aa", ID: "part00000", Metrics: []float64{524288}, Payload: json.RawMessage(append(append([]byte(`{"data":"`), bytes.Repeat([]byte{'x'}, 512<<10)...), []byte(`"}`)...))})
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		decode func([]byte, *RecordMetrics) error
	}{
		{"full-json", func(raw []byte, row *RecordMetrics) error { return json.Unmarshal(raw, row) }},
		{"header", unmarshalRecordMetrics},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var row RecordMetrics
				if err := tc.decode(raw, &row); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
