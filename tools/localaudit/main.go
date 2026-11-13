// localaudit reads an offline database without rewriting it.
package main

import (
	"encoding/json"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/storage"
	"os"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: localaudit file.causal.db (node must be stopped)")
		os.Exit(2)
	}
	report, err := storage.AuditOfflineFile(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(report)
}
