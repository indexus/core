package indexus

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestPeerWireContract(t *testing.T) {
	var fixture struct {
		Peers  []struct{ Name, IDHex, RoutingKey string }
		Limits struct{ ReadLocations, ContentRecords, ContentParts, ContentBytes, ContentLocationLength int }
		Sets   struct{ Precision, PropertyCount, MetricScale int }
		Entry  struct {
			Location string
			Count    int
			Metrics  []float64
		}
		Redirect             SetsRedirect
		BodyHex, EnvelopeHex string
	}
	raw, err := os.ReadFile("testdata/peer-wire.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	limits := fixture.Limits
	projection := fixture.Sets
	if limits.ReadLocations != MaxReadLocations || limits.ContentRecords != MaxContentRecords || limits.ContentParts != MaxContentParts || limits.ContentBytes != MaxContentBytes || limits.ContentLocationLength != ContentLocationLength || projection.Precision != SetsPrecision || projection.PropertyCount != SetsPropertyCount || projection.MetricScale != SetsMetricScale {
		t.Fatal("Go peer contract differs from shared SDK fixture")
	}
	for _, peer := range fixture.Peers {
		expected, _ := hex.DecodeString(peer.IDHex)
		actual, err := BASE64.Decode(peer.Name)
		if err != nil || !bytes.Equal(actual, expected) || BASE64.Encode(expected) != peer.Name {
			t.Fatalf("peer name encoding differs: %+v", peer)
		}
		header, err := base64.RawURLEncoding.DecodeString(peer.RoutingKey)
		if err != nil || !bytes.Equal(header, expected) {
			t.Fatalf("routing header differs: %+v", peer)
		}
	}
	set := NewSet()
	entry := fixture.Entry
	set.Put(entry.Location, NewAbelian(entry.Count, entry.Metrics))
	body, err := EncodeSets(map[string]*Set{"@": set}, []string{"@"}, SetsPrecision, SetWireProperties())
	if err != nil {
		t.Fatal(err)
	}
	expected, _ := hex.DecodeString(fixture.BodyHex)
	if !bytes.Equal(body, expected) {
		t.Fatalf("sets bytes %x != %x", body, expected)
	}
	expected, _ = hex.DecodeString(fixture.EnvelopeHex)
	if actual := EncodeSetsEnvelope(body, []SetsRedirect{fixture.Redirect}); !bytes.Equal(actual, expected) {
		t.Fatalf("envelope bytes %x != %x", actual, expected)
	}
	for length := 4; length < 8; length++ {
		if _, _, _, err := DecodeSetsEnvelope(expected[:length]); err == nil {
			t.Fatalf("truncated IXS1 header accepted at %d", length)
		}
	}
}
