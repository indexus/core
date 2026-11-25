package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/indexus/go-indexus-core/internal/tree"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

func controlBytes(t *testing.T, s *Store) (control, knowledge []byte) {
	t.Helper()
	_ = s.view(func(tx *Tx) error {
		control, knowledge = bytes.Clone(tx.value(meta(causalKey))), bytes.Clone(tx.value(meta(knowledgeKey)))
		return nil
	})
	return control, knowledge
}

// splitGenesis is a valid certificate on any store sharing the genesis: it
// is knowledge only and installs nothing.
func splitGenesis(genesis causal.Genesis, to causal.Holder) causal.Certificate {
	half := tree.Region{Mask: [12]byte{0x80}, Value: [12]byte{0x80}}
	rest := tree.Region{Mask: [12]byte{0x80}}
	return causal.Certificate{Cluster: genesis.Cluster, Operation: "split", Previous: genesis.Token(), From: genesis.Holder,
		Outputs: []causal.Grant{{Region: half, Holder: to}, {Region: rest, Holder: genesis.Holder}}}
}

// E5b. The knowledge lives under its own key; the control document holds its
// digest, so a change of knowledge alone still changes the control bytes that
// permission caches key on.
func TestKnowledgeKeyKeysControlCaches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	store := openTestData(t, path, "D")
	initTestCausal(t, store)
	before, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	control, _ := controlBytes(t, store)

	// A knowledge-only change: the control bytes must change with it.
	other := causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"}
	certificate := splitGenesis(before.Genesis, other)
	if err := store.MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{certificate}}); err != nil {
		t.Fatal(err)
	}
	after, knowledge := controlBytes(t, store)
	if bytes.Equal(control, after) {
		t.Fatal("a knowledge change left the control bytes unchanged: caches would serve stale authority")
	}
	var stored map[string]json.RawMessage
	if err := json.Unmarshal(after, &stored); err != nil {
		t.Fatal(err)
	}
	if _, inline := stored["Delta"]; inline || knowledge == nil {
		t.Fatalf("knowledge not under its own key: inline=%v key=%d bytes", inline, len(knowledge))
	}
	state, err := store.CausalState()
	if err != nil || len(state.Delta.Certificates) != 1 || state.Knowledge != causal.Hash(state.Delta) {
		t.Fatalf("split form not read back: %v", err)
	}
	snapshot, err := store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if holder, _, err := snapshot.HolderOfZone(zoneAt(t, 0x80)); err != nil || holder != other {
		t.Fatalf("authority cache missed the certificate: %v %v", holder, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openTestData(t, path, "D")
	defer store.Close()
	reopened, err := store.CausalState()
	if err != nil || causal.Hash(reopened.Delta) != causal.Hash(state.Delta) {
		t.Fatalf("split form lost on reopen: %v", err)
	}
}

// A disk holding control state in a shape this build no longer reads is
// refused when it opens, with ErrUnsupportedFormat: never read wrong. A disk
// this build wrote reopens.
func TestOpenRefusesRetiredControlShapes(t *testing.T) {
	for name, retire := range map[string]func(tx *Tx, state CausalState) error{
		"none (this build)": func(*Tx, CausalState) error { return nil },
		"ancestry-only authority format": func(tx *Tx, _ CausalState) error {
			return tx.put(meta(storageFormatKey), []byte("indexus-flat-1"))
		},
		"checkpoint without durable successors": func(tx *Tx, _ CausalState) error {
			return tx.put(meta(storageFormatKey), []byte("indexus-flat-2"))
		},
		"no version key": func(tx *Tx, _ CausalState) error { return tx.del(meta(controlVersionKey)) },
		"inline knowledge (before E5b)": func(tx *Tx, state CausalState) error {
			state.Knowledge = causal.Digest{}
			return tx.putJSON(meta(causalKey), state)
		},
		"zone states in the document (before XFER-KEYS-1)": func(tx *Tx, _ CausalState) error {
			raw := tx.value(meta(causalKey))
			var doc map[string]json.RawMessage
			if err := json.Unmarshal(raw, &doc); err != nil {
				return err
			}
			doc["Transfers"] = json.RawMessage(`{"warm":{"Zones":{"z":{"Frozen":true}}}}`)
			out, err := json.Marshal(doc)
			if err != nil {
				return err
			}
			return tx.put(meta(causalKey), out)
		},
		"old discovery journal": func(tx *Tx, _ CausalState) error {
			return tx.put(key(retiredZonesBucket, []byte("warm"), []byte("z")), []byte{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "d.db")
			store := openTestData(t, path, "D")
			initTestCausal(t, store)
			state, err := store.CausalState()
			if err != nil {
				t.Fatal(err)
			}
			state.Delta = causal.TopologyDelta{}
			if err := store.update(func(tx *Tx) error { return retire(tx, state) }); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(path, "D", "test", 1<<24)
			if name == "none (this build)" {
				if err != nil {
					t.Fatalf("a disk of this build was refused: %v", err)
				}
				reopened.Close()
				return
			}
			if err == nil {
				reopened.Close()
			}
			if !errors.Is(err, ErrUnsupportedFormat) {
				t.Fatalf("open: %v, want ErrUnsupportedFormat", err)
			}
		})
	}
}

// Mixed versions or a torn write are refused, never resolved by guessing.
func TestKnowledgeKeyRefusesInconsistentDocuments(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	defer store.Close()
	initTestCausal(t, store)
	state, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	other := causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"}
	if err := store.MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{splitGenesis(state.Genesis, other)}}); err != nil {
		t.Fatal(err)
	}
	state, _ = store.CausalState()
	for name, corrupt := range map[string]func(tx *Tx) error{
		"knowledge twice": func(tx *Tx) error { // Delta and its digest, as another build wrote it
			if err := tx.del(meta(controlVersionKey)); err != nil {
				return err
			}
			return tx.putJSON(meta(causalKey), state)
		},
		"altered key": func(tx *Tx) error {
			raw := bytes.Clone(tx.value(meta(knowledgeKey)))
			raw[len(raw)-2] ^= 1
			return tx.put(meta(knowledgeKey), raw)
		},
		"missing key": func(tx *Tx) error { return tx.del(meta(knowledgeKey)) },
	} {
		err := store.update(func(tx *Tx) error {
			if err := corrupt(tx); err != nil {
				return err
			}
			_, err := readCausalControl(tx)
			if err == nil {
				return errors.New("accepted")
			}
			return errRollback
		})
		if !errors.Is(err, errRollback) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

var errRollback = errors.New("rollback")

func zoneAt(t *testing.T, first byte) tree.ZoneKey {
	t.Helper()
	return tree.ZoneKey{Collection: "c", Location: "x", ID: tree.ID{first}}
}

// readKnowledge caches decoded knowledge and hands out copies that callers
// append to. A copy sharing any slice or map with the cached value would let
// one transaction change what the next one reads.
func TestTopologyDeltaCloneIsDeep(t *testing.T) {
	var original causal.TopologyDelta
	fillValue(reflect.ValueOf(&original).Elem(), 0)
	before, _ := json.Marshal(original)
	copied := original.Clone()
	if raw, _ := json.Marshal(copied); !bytes.Equal(raw, before) {
		t.Fatal("clone differs from its source")
	}
	mutateValue(reflect.ValueOf(&copied).Elem(), 0)
	if raw, _ := json.Marshal(copied); bytes.Equal(raw, before) {
		t.Fatal("mutation reached nothing")
	}
	if after, _ := json.Marshal(original); !bytes.Equal(after, before) {
		t.Fatalf("changing a clone changed its source:\n%s\n%s", before, after)
	}
}

func fillValue(v reflect.Value, depth int) {
	if depth > 10 {
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("x")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1)
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			fillValue(v.Index(i), depth+1)
		}
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fillValue(s.Index(0), depth+1)
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		key, value := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fillValue(key, depth+1)
		fillValue(value, depth+1)
		m.SetMapIndex(key, value)
		v.Set(m)
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		fillValue(p.Elem(), depth+1)
		v.Set(p)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanSet() {
				fillValue(v.Field(i), depth+1)
			}
		}
	}
}

// mutateValue changes every leaf reachable through slice elements, map values
// and pointer targets, so anything shared with another value changes there.
func mutateValue(v reflect.Value, depth int) {
	if depth > 10 {
		return
	}
	switch v.Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		if v.CanSet() {
			switch v.Kind() {
			case reflect.String:
				v.SetString("changed")
			case reflect.Bool:
				v.SetBool(false)
			case reflect.Float32, reflect.Float64:
				v.SetFloat(7)
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				v.SetUint(7)
			default:
				v.SetInt(7)
			}
		}
	case reflect.Array, reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			mutateValue(v.Index(i), depth+1)
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			value := reflect.New(v.Type().Elem()).Elem()
			value.Set(v.MapIndex(key))
			mutateValue(value, depth+1)
			v.SetMapIndex(key, value)
		}
		extra := reflect.New(v.Type().Key()).Elem()
		mutateValue(extra, depth+1)
		v.SetMapIndex(extra, reflect.New(v.Type().Elem()).Elem())
	case reflect.Pointer:
		if !v.IsNil() {
			mutateValue(v.Elem(), depth+1)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			mutateValue(v.Field(i), depth+1)
		}
	}
}

// Callers change the knowledge they read; the cached value must not change.
func TestKnowledgeReadsAreIndependentCopies(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	defer store.Close()
	initTestCausal(t, store)
	state, _ := store.CausalState()
	other := causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"}
	if err := store.MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{splitGenesis(state.Genesis, other)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CausalState(); err != nil { // decodes and caches
		t.Fatal(err)
	}
	first, _ := store.CausalState() // served by the cache
	want := causal.Hash(first.Delta)
	first.Delta.Certificates[0].Outputs[0].Holder.VNode = "changed"
	first.Delta.Certificates = append(first.Delta.Certificates[:1], first.Delta.Certificates[0])
	second, err := store.CausalState()
	if err != nil || causal.Hash(second.Delta) != want {
		t.Fatalf("a caller's change reached the cached knowledge: %v", err)
	}
}
