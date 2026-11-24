package mesh

import (
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// Populate all exported fields, including nested slices/maps. This catches a
// newly added mutable field that a typed copier accidentally leaves shared.
func fillKnowledgeValue(v reflect.Value, marker int64) {
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fillKnowledgeValue(v.Elem(), marker)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			fillKnowledgeValue(v.Field(i), marker)
		}
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := 0; i < v.Len(); i++ {
			fillKnowledgeValue(v.Index(i), marker)
		}
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			fillKnowledgeValue(v.Index(i), marker)
		}
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		key := reflect.New(v.Type().Key()).Elem()
		value := reflect.New(v.Type().Elem()).Elem()
		fillKnowledgeValue(key, marker)
		fillKnowledgeValue(value, marker)
		v.SetMapIndex(key, value)
	case reflect.String:
		v.SetString(string(rune('a' + marker)))
	case reflect.Int, reflect.Int64, reflect.Int32, reflect.Int16, reflect.Int8:
		v.SetInt(marker)
	case reflect.Uint, reflect.Uint64, reflect.Uint32, reflect.Uint16, reflect.Uint8:
		v.SetUint(uint64(marker))
	case reflect.Float64, reflect.Float32:
		v.SetFloat(float64(marker))
	default:
		panic("extend clone coverage for " + v.Type().String())
	}
}
func TestKnowledgeFrameTypedCopiesMatchWireAndOwnAllFields(t *testing.T) {
	t.Parallel()
	var source Knowledge
	fillKnowledgeValue(reflect.ValueOf(&source).Elem(), 1)
	expected, _ := json.Marshal(source)
	frame, err := makeKnowledgeFrame(source)
	if err != nil {
		t.Fatal(err)
	}
	// Mutate the caller's source in place, then check the stored frame.
	mutateKnowledgeValue(reflect.ValueOf(&source).Elem())
	for range 2 {
		copy, err := frame.copy()
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(copy)
		if string(raw) != string(expected) {
			t.Fatal("copy changed canonical wire contents or aliased another object")
		}
		if frame.version != causal.Digest(sha256.Sum256(expected)) {
			t.Fatal("wire version changed")
		}
		mutateKnowledgeValue(reflect.ValueOf(&copy).Elem())
	}
}

// Mutate existing backing storage, rather than replacing the containers.
func mutateKnowledgeValue(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			mutateKnowledgeValue(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			mutateKnowledgeValue(v.Field(i))
		}
	case reflect.Array, reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			mutateKnowledgeValue(v.Index(i))
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			value := reflect.New(v.Type().Elem()).Elem()
			value.Set(v.MapIndex(key))
			fillKnowledgeValue(value, 7)
			v.SetMapIndex(key, value)
		}
	default:
		fillKnowledgeValue(v, 7)
	}
}
func BenchmarkKnowledgeFrameCopies(b *testing.B) {
	var source Knowledge
	fillKnowledgeValue(reflect.ValueOf(&source).Elem(), 1)
	source.Delta.ZoneTransfers = make([]causal.ZoneTransfer, 4096)
	frame, _ := makeKnowledgeFrame(source)
	raw, _ := json.Marshal(source)
	b.Run("typed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			copy, _ := frame.copy()
			if len(copy.Delta.ZoneTransfers) != 4096 {
				b.Fatal("copy")
			}
		}
	})
	b.Run("json-reference", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var copy Knowledge
			if err := json.Unmarshal(raw, &copy); err != nil {
				b.Fatal(err)
			}
		}
	})
}
