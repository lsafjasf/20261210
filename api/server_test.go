package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"snapstore/store"
)

func newTestServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	db := store.Open(store.Config{Shards: 4, MemoryLimit: 1 << 20})
	t.Cleanup(db.Close)
	server := New(db)
	testServer := httptest.NewServer(server.Handler())
	t.Cleanup(testServer.Close)
	return server, testServer
}

func httpRequest(t *testing.T, method, url, body string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	request, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return response, payload
}

func decodeJSON[T any](t *testing.T, payload []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(payload, &value); err != nil {
		t.Fatalf("decode %s: %v", payload, err)
	}
	return value
}

func TestHTTPSnapshotLifecycleAndConsistency(t *testing.T) {
	_, testServer := newTestServer(t)
	baseURL := testServer.URL

	response, payload := httpRequest(t, http.MethodPut, baseURL+"/v1/key/hot", "old-value")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("PUT old status = %d body=%s", response.StatusCode, payload)
	}
	if response.Header.Get("X-Key-Sequence") != "1" {
		t.Fatalf("X-Key-Sequence = %q, want 1", response.Header.Get("X-Key-Sequence"))
	}
	putRecord := decodeJSON[recordResponse](t, payload)
	if putRecord.Key != "hot" || putRecord.Sequence != 1 || putRecord.ValueBase64 != "b2xkLXZhbHVl" {
		t.Fatalf("PUT record = %+v", putRecord)
	}

	response, payload = httpRequest(t, http.MethodPost, baseURL+"/v1/snapshots", "")
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("create snapshot status = %d body=%s", response.StatusCode, payload)
	}
	snapshot := decodeJSON[store.SnapshotInfo](t, payload)
	if snapshot.ID == "" || snapshot.Sequence != 1 || snapshot.TTLSeconds != 30 {
		t.Fatalf("snapshot info = %+v", snapshot)
	}

	response, payload = httpRequest(t, http.MethodPut, baseURL+"/v1/key/hot", "new-value")
	if response.StatusCode != http.StatusOK || response.Header.Get("X-Key-Sequence") != "2" {
		t.Fatalf("PUT new status=%d headers=%v body=%s", response.StatusCode, response.Header, payload)
	}

	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+snapshot.ID+"/key/hot", "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("snapshot key status=%d body=%s", response.StatusCode, payload)
	}
	if response.Header.Get("X-Snapshot-Sequence") != "1" || response.Header.Get("X-Key-Sequence") != "1" {
		t.Fatalf("snapshot headers = %v", response.Header)
	}
	snapshotRecord := decodeJSON[recordResponse](t, payload)
	if snapshotRecord.ValueBase64 != "b2xkLXZhbHVl" || snapshotRecord.Sequence != 1 {
		t.Fatalf("snapshot record = %+v, want old value/sequence 1", snapshotRecord)
	}

	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+snapshot.ID+"/scan?limit=10", "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("scan status=%d body=%s", response.StatusCode, payload)
	}
	scan := decodeJSON[scanResponse](t, payload)
	if scan.Count != 1 || scan.Sequence != 1 || len(scan.Records) != 1 {
		t.Fatalf("scan = %+v", scan)
	}

	response, payload = httpRequest(t, http.MethodPost, baseURL+"/v1/snapshots/"+snapshot.ID+"/close", "")
	if response.StatusCode != http.StatusOK || !strings.Contains(string(payload), `"closed":true`) {
		t.Fatalf("close status=%d body=%s", response.StatusCode, payload)
	}
	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+snapshot.ID, "")
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("closed snapshot status = %d body=%s, want 404", response.StatusCode, payload)
	}

	response, payload = httpRequest(t, http.MethodPost, baseURL+"/v1/snapshots?ttl=10ms", "")
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("short TTL snapshot status=%d body=%s", response.StatusCode, payload)
	}
	shortSnapshot := decodeJSON[store.SnapshotInfo](t, payload)
	time.Sleep(30 * time.Millisecond)
	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+shortSnapshot.ID, "")
	if response.StatusCode != http.StatusNotFound || !strings.Contains(string(payload), `"not_found"`) {
		t.Fatalf("expired snapshot status=%d body=%s, want 404 not_found", response.StatusCode, payload)
	}

	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/key/missing", "")
	if response.StatusCode != http.StatusNotFound || !strings.Contains(string(payload), "key not found") {
		t.Fatalf("missing key status=%d body=%s", response.StatusCode, payload)
	}

	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+shortSnapshot.ID+"/scan?limit=-1", "")
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("expired scan status=%d body=%s, want snapshot lookup 404", response.StatusCode, payload)
	}

	response, payload = httpRequest(t, http.MethodDelete, baseURL+"/v1/key/missing", "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("DELETE missing status=%d body=%s", response.StatusCode, payload)
	}
	deleted := decodeJSON[recordResponse](t, payload)
	if !deleted.Deleted || deleted.Sequence != 3 {
		t.Fatalf("DELETE missing record = %+v, want deleted sequence 3", deleted)
	}
}

func TestHTTPScanRejectsInvalidLimitAndRange(t *testing.T) {
	_, testServer := newTestServer(t)
	baseURL := testServer.URL
	_, payload := httpRequest(t, http.MethodPost, baseURL+"/v1/key/k", "v")
	_ = payload
	response, payload := httpRequest(t, http.MethodPost, baseURL+"/v1/snapshots", "")
	snapshot := decodeJSON[store.SnapshotInfo](t, payload)

	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+snapshot.ID+"/scan?limit=bogus", "")
	if response.StatusCode != http.StatusBadRequest || !strings.Contains(string(payload), "limit must be a non-negative integer") {
		t.Fatalf("bogus limit status=%d body=%s", response.StatusCode, payload)
	}
	response, payload = httpRequest(t, http.MethodGet, baseURL+"/v1/snapshots/"+snapshot.ID+"/scan?start=z&end=a", "")
	if response.StatusCode != http.StatusBadRequest || !strings.Contains(string(payload), "invalid scan range") {
		t.Fatalf("bad range status=%d body=%s", response.StatusCode, payload)
	}
}
