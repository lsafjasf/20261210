// Demo wires the engine to an HTTP admin endpoint and drives a small
// workload so the lineage view and owner retirement can be observed:
//
//	go run ./cmd/demo
//	curl -s localhost:8080/lineage | jq
//	curl -s -XPOST localhost:8080/owners/tenant-a/retire
//	curl -s localhost:8080/stats | jq
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"lineageengine/pkg/engine"
)

func main() {
	e, err := engine.New(engine.Config{
		Workers:      16,
		QueueDepth:   256,
		ReapInterval: 50 * time.Millisecond,
		ReapGrace:    2 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	for _, owner := range []string{"tenant-a", "tenant-b"} {
		if err := e.RegisterOwner(owner); err != nil {
			log.Fatal(err)
		}
	}

	var root *engine.Unit
	pipeline := func(ctx context.Context) error {
		for i := 0; i < 3; i++ {
			if _, err := e.Spawn(ctx, root, "stage", stageWork, true); err != nil {
				return err
			}
		}
		<-ctx.Done()
		return ctx.Err()
	}
	root, err = e.Submit(context.Background(),
		engine.SubmitOptions{OwnerID: "tenant-a", Name: "pipeline"},
		pipeline, true)
	if err != nil {
		log.Fatal(err)
	}
	_ = root

	mux := http.NewServeMux()
	mux.Handle("/", e.AdminHandler())
	log.Println("admin listening on :8080 (GET /lineage, GET /stats, POST /owners/{id}/retire)")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func stageWork(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
