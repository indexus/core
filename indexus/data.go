package indexus

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type Item struct {
	RequestID  string          `json:"request_id,omitempty"`
	Collection string          `json:"collection"`
	Location   string          `json:"location"`
	Id         string          `json:"id"`
	Metrics    []float64       `json:"metrics"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	// Weight is how many items a pre-aggregated record stands for (0: one).
	Weight float64 `json:"weight,omitempty"`
	// Binary says Payload is the JSON string of the base64 of raw bytes;
	// /records?format=binary sends the bytes themselves.
	Binary bool `json:"binary,omitempty"`
	// Tombstone marks a delete record carried across Transfer / WAL replay.
	Tombstone bool   `json:"tombstone,omitempty"`
	Gen       uint64 `json:"gen,omitempty"`
	// Seq is the collection mutation counter at apply time. A handoff snapshot
	// cut at S mirrors only seq > S. Zero means unsequenced.
	Seq int64 `json:"seq,omitempty"`
	// Snapshot marks a leaf from the immutable cut (seq ≤ S).
	Snapshot bool `json:"snapshot,omitempty"`
	// Seal ends the snapshot stream. Seq is S.
	Seal bool `json:"seal,omitempty"`
	// Barrier is the freeze watermark F. Dest ACK requires applied ≥ Seq.
	Barrier bool `json:"barrier,omitempty"`
}

func (i Item) Content() string {
	if i.Tombstone {
		return fmt.Sprintf("tombstone|%s|%s|%s|%d", i.Collection, i.Location, i.Id, i.Gen)
	}
	metrics := make([]string, len(i.Metrics))
	for idx := range i.Metrics {
		metrics[idx] = fmt.Sprintf("%f", i.Metrics[idx])
	}
	content := fmt.Sprintf("%s|%s|%s|%s", i.Collection, i.Location, i.Id, strings.Join(metrics, ":"))
	if len(i.Payload) > 0 {
		content += "|" + base64.RawURLEncoding.EncodeToString(i.Payload)
	}
	return content
}

// ParseContent rebuilds an item from Content() or from a snapshot "item|…" line.
// Metrics used to be dropped on every WAL replay because Restore only copied
// collection/location/id; a crash then woke the node with empty aggregates.
func ParseContent(line string) (*Item, bool) {
	line = strings.TrimPrefix(line, "item|")
	if strings.HasPrefix(line, "tombstone|") {
		arr := strings.Split(line, "|")
		if len(arr) < 5 {
			return nil, false
		}
		var gen uint64
		fmt.Sscanf(arr[4], "%d", &gen)
		return &Item{
			Collection: arr[1],
			Location:   arr[2],
			Id:         arr[3],
			Tombstone:  true,
			Gen:        gen,
		}, true
	}
	arr := strings.Split(line, "|")
	if len(arr) < 3 {
		return nil, false
	}
	item := &Item{
		Collection: arr[0],
		Location:   arr[1],
		Id:         arr[2],
	}
	if len(arr) >= 4 && arr[3] != "" {
		parts := strings.Split(arr[3], ":")
		item.Metrics = make([]float64, 0, len(parts))
		for _, part := range parts {
			v, err := strconv.ParseFloat(part, 64)
			if err != nil {
				continue
			}
			item.Metrics = append(item.Metrics, v)
		}
	}
	if len(arr) >= 5 && arr[4] != "" {
		payload, err := base64.RawURLEncoding.DecodeString(arr[4])
		if err != nil || !json.Valid(payload) {
			return nil, false
		}
		item.Payload = payload
	}
	return item, true
}

type OpKind int

const (
	OpAdd OpKind = iota
	OpDelete
)

func (o OpKind) String() string {
	if o == OpDelete {
		return "delete"
	}
	return "add"
}

// Element is what the queue carries. Placement never stores a walk position:
// every attempt climbs from item.Location. via names peers that already
// declined on this attempt (cycle guard); it is cleared on requeue.
type Element struct {
	item *Item
	root string
	via  Visited
	op   OpKind

	meter bool
}

func NewElement(item *Item, root string) *Element {
	return &Element{
		item:  item,
		root:  root,
		op:    OpAdd,
		meter: true,
	}
}

func NewTransferElement(item *Item, root string) *Element {
	return &Element{
		item:  item,
		root:  root,
		op:    OpAdd,
		meter: false,
	}
}

func NewDeleteElement(item *Item, root string) *Element {
	return &Element{
		item: item,
		root: root,
		op:   OpDelete,
	}
}
