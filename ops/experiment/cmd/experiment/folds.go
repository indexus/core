package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"syscall"
	"time"
)

// folds holds or releases new cold folds on every vnode of the monitors file
// and prints how many answered. The conservation audit reads a loaded cluster
// under a hold; the contraction that follows a release is judged apart.
func folds(ctx context.Context, args []string) error {
	if len(args) != 2 || args[0] != "hold" && args[0] != "release" {
		return errors.New("usage: experiment folds hold|release MONITORS_FILE")
	}
	pool := auditMonitorPool{file: args[1]}
	if err := pool.refresh(); err != nil {
		return err
	}
	answered, err := setFoldsHeld(ctx, pool.candidates, args[0] == "hold")
	if err != nil {
		return err
	}
	if answered == 0 {
		return errors.New("no monitor answered the fold hold")
	}
	fmt.Println(answered)
	return nil
}

// A slot that refuses the connection runs no vnode and has nothing to hold.
// Any other failure leaves a vnode in an unknown state: the caller must not
// treat the cluster as held.
func setFoldsHeld(ctx context.Context, mons []string, held bool) (int, error) {
	answers := make([]bool, len(mons))
	failures := make([]error, len(mons))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i, mon := range mons {
		wg.Add(1)
		go func(i int, mon string) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			answers[i], failures[i] = setFoldHeld(ctx, mon, held)
		}(i, mon)
	}
	wg.Wait()
	answered := 0
	for _, ok := range answers {
		if ok {
			answered++
		}
	}
	return answered, errors.Join(failures...)
}

func setFoldHeld(ctx context.Context, mon string, held bool) (bool, error) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("%s/debug/folds?held=%t", mon, held)
	req, err := http.NewRequestWithContext(call, http.MethodPost, endpoint, nil)
	if err != nil {
		return false, err
	}
	res, err := client.Do(req)
	if errors.Is(err, syscall.ECONNREFUSED) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return false, fmt.Errorf("fold hold not confirmed at %s: status %d", mon, res.StatusCode)
	}
	var answer struct {
		Held *bool `json:"held"`
	}
	if err = json.NewDecoder(res.Body).Decode(&answer); err != nil || answer.Held == nil || *answer.Held != held {
		return false, fmt.Errorf("fold hold not confirmed at %s: answer %v", mon, err)
	}
	return true, nil
}
