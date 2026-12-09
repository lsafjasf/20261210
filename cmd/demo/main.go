// Command demo walks a full online-patch lifecycle:
//
//  1. gen-a (old code) serves as primary, gen-b (patched code) runs shadow.
//  2. Shadow results match -> zero mismatches, safe to cut over.
//  3. A second "bad patch" is shadowed, mismatches appear, and the manager
//     rolls back to the known-good generation without stopping traffic.
//
// Run with: go run ./cmd/demo
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"hotpatch/hotpatch"
)

type calcGen struct {
	name string
	fn   func(int) int
}

func (g *calcGen) Name() string { return g.name }

func (g *calcGen) Invoke(_ context.Context, req hotpatch.Request) (hotpatch.Response, error) {
	n, ok := req.Payload.(int)
	if !ok {
		return hotpatch.Response{}, errors.New("payload must be int")
	}
	return hotpatch.Response{Body: g.fn(n)}, nil
}

func (g *calcGen) Close(context.Context) error { return nil }

func main() {
	mgr := hotpatch.NewManager(
		hotpatch.WithShadowTimeout(500*time.Millisecond),
		hotpatch.WithRollbackTimeout(3*time.Second),
	)
	defer func() { _ = mgr.Close(context.Background()) }()

	old := &calcGen{name: "gen-a", fn: func(n int) int { return n * 2 }}
	patched := &calcGen{name: "gen-b", fn: func(n int) int { return n * 2 }}
	badPatch := &calcGen{name: "gen-bug", fn: func(n int) int { return n*2 + 1 }}

	must(mgr.Register(old, nil))
	must(mgr.Register(patched, nil))
	must(mgr.Register(badPatch, nil))

	// --- Stage 1: old code primary, patched code shadows ----------------
	must(mgr.Promote("gen-a"))
	must(mgr.SetShadow("gen-b"))
	sendTraffic(mgr, 1000)
	s := mgr.Snapshot()
	fmt.Printf("[stage1] primary=%s shadow=%s mismatch=%d match=%d bizErrRate=%.4f p99=%v\n",
		s.Primary, s.Shadow, s.ShadowMismatches, s.ShadowMatches, s.BusinessErrRate, s.PrimaryP99)

	// --- Stage 2: atomic cutover to the verified patch ------------------
	must(mgr.Promote("gen-b"))
	sendTraffic(mgr, 500)
	s = mgr.Snapshot()
	fmt.Printf("[stage2] primary=%s shadow=%s requests=%d errRate=%.4f (no downtime)\n",
		s.Primary, s.Shadow, s.TotalRequests, s.BusinessErrRate)

	// --- Stage 3: bad patch shadows, diff catches divergence ------------
	must(mgr.SetShadow("gen-bug"))
	sendTraffic(mgr, 200)
	mgr.WaitDrained()
	s = mgr.Snapshot()
	fmt.Printf("[stage3] shadow=%s mismatch=%d sample=%q\n",
		s.Shadow, s.ShadowMismatches, mgr.Mismatches()[0].Detail)

	// --- Stage 4: bad patch gets promoted then auto-rolled-back ---------
	must(mgr.Promote("gen-bug"))
	cutover, err := mgr.Rollback(context.Background(), "gen-b")
	must(err)
	s = mgr.Snapshot()
	fmt.Printf("[stage4] auto rollback to %s, cutover=%v (limit 3s)\n", s.Primary, cutover)

	// Traffic continues uninterrupted throughout.
	sendTraffic(mgr, 300)
	s = mgr.Snapshot()
	fmt.Printf("[final]   primary=%s total=%d bizErrors=%d errRate=%.4f p99=%v cpu=%.1f%%\n",
		s.Primary, s.TotalRequests, s.BusinessErrors, s.BusinessErrRate, s.PrimaryP99,
		s.CPUUtilisation*100)
}

func sendTraffic(mgr *hotpatch.Manager, n int) {
	for i := 1; i <= n; i++ {
		_, err := mgr.Invoke(context.Background(), hotpatch.Request{
			ID:      fmt.Sprintf("req-%d", i),
			Payload: i,
		})
		must(err)
	}
	mgr.WaitDrained()
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
