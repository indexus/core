package storage

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
)

// The history row is assembled around the record already encoded for the
// digest. It must stay the bytes json.Marshal gives for the Mutation: stored
// rows and the peers that decode them know no other form.
func TestMutationJSONIsTheMarshalOfTheMutation(t *testing.T) {
	records := []Record{
		{Collection: "0000000000000001", Location: "A", ID: "plain", Metrics: []float64{1, 2.5, -3e300}},
		{Collection: "0000000000000001", Location: "Az09-_", ID: `quote"back\slash`, Payload: json.RawMessage(`{ "html": "<a&b>", "u": "é\u2028" }`)},
		{Collection: "0000000000000001", Location: "B", ID: "weighted", Weight: 2.5, Metrics: []float64{}},
		{Collection: "0000000000000001", Location: "B", ID: "binary", Binary: true, Payload: json.RawMessage(`"AAEC"`)},
		{Collection: "0000000000000001", Location: "C", ID: "deleted", Deleted: true},
		{Collection: "0000000000000001", Location: "C", ID: "unit weight", Weight: 1},
	}
	requests := []string{"w1", `id "with" quotes`, "<html&>", "é\u2028\x00", ""}
	seqs := []uint64{1, 42, math.MaxUint64}
	for i, record := range records {
		request := requests[i%len(requests)]
		if request == "" {
			request = "fallback"
		}
		w, err := newWriteRequest(request, record)
		if err != nil {
			t.Fatal(err)
		}
		for _, seq := range seqs {
			want, err := json.Marshal(Mutation{RequestID: w.requestID, Seq: seq, Record: w.record})
			if err != nil {
				t.Fatal(err)
			}
			got, err := w.mutationJSON(seq)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("record %q seq %d:\n got %s\nwant %s", record.ID, seq, got, want)
			}
			var back Mutation
			if err := json.Unmarshal(got, &back); err != nil || back.Seq != seq || back.RequestID != w.requestID {
				t.Fatalf("record %q: decoded %+v, %v", record.ID, back, err)
			}
		}
	}
}
