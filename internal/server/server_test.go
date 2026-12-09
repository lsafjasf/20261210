package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"worksetcache/internal/cache"
	"worksetcache/internal/convergence"
)

func newTestServer(t *testing.T) (*httptest.Server, *convergence.Controller) {
	t.Helper()
	c := cache.New(8, 1000)
	cfg := convergence.DefaultConfig()
	cfg.Mode = convergence.ModeOff
	cfg.ReleaseMinGap = time.Hour
	ctl := convergence.New(c, cfg)
	ctl.Start()
	t.Cleanup(ctl.Stop)
	srv := httptest.NewServer(New(c, ctl).Handler())
	t.Cleanup(srv.Close)
	return srv, ctl
}

func TestPutGetLifecycle(t *testing.T) {
	srv, _ := newTestServer(t)

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/put?k=foo", strings.NewReader("bar"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put status=%d", resp.StatusCode)
	}

	resp, err = http.Get(srv.URL + "/get?k=foo")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get status=%d", resp.StatusCode)
	}

	resp, _ = http.Get(srv.URL + "/get?k=nope")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing key status=%d want 404", resp.StatusCode)
	}
}

func TestLiveConvergenceToggle(t *testing.T) {
	srv, ctl := newTestServer(t)

	body := `{"mode":"on","retain_for_ms":1000,"shards_per_tick":2}`
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/convergence", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("toggle status=%d", resp.StatusCode)
	}
	if ctl.Config().Mode != convergence.ModeOn {
		t.Fatalf("mode=%s want on", ctl.Config().Mode)
	}

	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/admin/convergence",
		strings.NewReader(`{"mode":"bogus"}`))
	resp, _ = http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid mode status=%d want 400", resp.StatusCode)
	}
}

func TestStatsReporting(t *testing.T) {
	srv, _ := newTestServer(t)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/put?k=x", strings.NewReader("1234"))
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()

	resp, err := http.Get(srv.URL + "/admin/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st statsResponse
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.Cache.Entries != 1 || st.Requests.Total != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	if st.Rejections != 0 {
		t.Fatalf("rejections=%d must stay zero", st.Rejections)
	}
	if st.RSSBytes <= 0 {
		t.Fatal("RSS not reported")
	}
}
