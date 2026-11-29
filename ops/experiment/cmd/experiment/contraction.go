package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"syscall"
	"time"
)

// contraction follows a fleet after its folds are released, one line per
// census, until it has stayed still for -quiet or -max has passed. A survivor
// waits one cool window before it folds again, so a few calm polls are not
// rest. The command observes; it fails only when it cannot start.
func contraction(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("contraction", flag.ExitOnError)
	limit := fs.Duration("max", 30*time.Minute, "stop observing after this long")
	rest := fs.Duration("quiet", 150*time.Second, "time without movement that counts as rest")
	every := fs.Duration("every", 10*time.Second, "time between two censuses")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: experiment contraction [-max 30m] [-quiet 150s] [-every 10s] MONITORS_FILE")
	}
	pool := auditMonitorPool{file: fs.Arg(0)}
	fmt.Fprintln(out, "# seconds moving serving machines folds aborted items moved_items")
	started := time.Now()
	calm := started
	var before map[string]vnodeShape
	moved := int64(0)
	for time.Since(started) < *limit && time.Since(calm) < *rest {
		fleet, moving, err := pool.census(ctx)
		shapes, shapeErr := fleetShape(ctx, fleet)
		at := int(time.Since(started).Seconds())
		if err != nil || shapeErr != nil {
			// An unknown census is not a calm one.
			calm = time.Now()
			fmt.Fprintf(out, "%d unknown\n", at)
		} else {
			if moving != 0 {
				calm = time.Now()
			}
			moved += itemsLeft(before, shapes)
			before = shapes
			total := sumShapes(shapes)
			fmt.Fprintf(out, "%d %d %d %d %d %d %d %d\n", at, moving, total.serving, total.machines, total.folds, total.aborted, total.items, moved)
		}
		if err := waitAuditInterval(ctx, *every); err != nil {
			return err
		}
	}
	if time.Since(calm) >= *rest {
		fmt.Fprintf(out, "at rest after %ds\n", int(calm.Sub(started).Seconds()))
	} else {
		fmt.Fprintf(out, "still moving after %ds\n", int(limit.Seconds()))
	}
	return nil
}

// vnodeShape is what one vnode reports of its part in the contraction. It
// serves while it holds a share of the address space, items or not.
type vnodeShape struct {
	serving               bool
	machine               string
	items, folds, aborted int64
}

type fleetTotal struct {
	serving               int // vnodes that still hold a share of the address space
	machines              int // machines that run at least one of them
	folds, aborted, items int64
}

func sumShapes(shapes map[string]vnodeShape) fleetTotal {
	var total fleetTotal
	machines := map[string]bool{}
	for _, shape := range shapes {
		if shape.serving {
			total.serving++
			machines[shape.machine] = true
		}
		total.folds += shape.folds
		total.aborted += shape.aborted
		total.items += shape.items
	}
	total.machines = len(machines)
	return total
}

// itemsLeft is how many items left a vnode between two censuses. No client
// writes or deletes during a contraction, so an item that leaves was copied
// to a survivor. A vnode that stopped answering counts for what it held.
func itemsLeft(before, now map[string]vnodeShape) int64 {
	left := int64(0)
	for id, was := range before {
		if is := now[id]; is.items < was.items {
			left += was.items - is.items
		}
	}
	return left
}

// fleetShape reads the shape of every vnode of the census, by vnode identity.
func fleetShape(ctx context.Context, fleet map[string]string) (map[string]vnodeShape, error) {
	var mu sync.Mutex
	shapes := make(map[string]vnodeShape, len(fleet))
	var failures []error
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for mon, id := range fleet {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			shape, alive, err := readShape(ctx, mon)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, err)
			} else if alive {
				shapes[id] = shape
			}
		})
	}
	wg.Wait()
	return shapes, errors.Join(failures...)
}

func readShape(ctx context.Context, mon string) (vnodeShape, bool, error) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := getContext(call, mon+"/metrics")
	if errors.Is(err, syscall.ECONNREFUSED) {
		return vnodeShape{}, false, nil // stopped since the census
	}
	if err != nil {
		return vnodeShape{}, false, err
	}
	defer res.Body.Close()
	var m struct {
		Storage  *struct{ Items int64 } `json:"storage"`
		Share    *float64               `json:"native_address_share"`
		Handoffs *struct {
			Folds   int64 `json:"folds"`
			Aborted int64 `json:"folds_aborted"`
		} `json:"handoffs"`
	}
	err = json.NewDecoder(res.Body).Decode(&m)
	if res.StatusCode != http.StatusOK || err != nil || m.Storage == nil || m.Handoffs == nil {
		return vnodeShape{}, false, fmt.Errorf("no contraction metrics at %s: status=%d decode=%v", mon, res.StatusCode, err)
	}
	shape := vnodeShape{items: m.Storage.Items, folds: m.Handoffs.Folds, aborted: m.Handoffs.Aborted}
	if address, err := url.Parse(mon); err == nil {
		shape.machine = address.Hostname()
	}
	// A store that cannot tell its share is judged by what it holds.
	shape.serving = shape.items > 0
	if m.Share != nil {
		shape.serving = *m.Share > 0
	}
	return shape, true, nil
}
