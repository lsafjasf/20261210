package engine

import (
	"encoding/json"
	"net/http"
	"strings"
)

// AdminHandler exposes the lineage view, owner retirement and metrics over
// HTTP. Mount it on any mux: mux.Handle("/engine/", engine.AdminHandler())
func (e *Engine) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/lineage", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, e.LineageSnapshot())
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, e.Snapshot())
	})
	mux.HandleFunc("/owners/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		// POST /owners/{id}/retire
		id := strings.TrimPrefix(r.URL.Path, "/owners/")
		id = strings.TrimSuffix(id, "/retire")
		id = strings.Trim(id, "/")
		if id == "" {
			http.Error(w, "owner id required", http.StatusBadRequest)
			return
		}
		if err := e.RetireOwner(id); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]string{"retired": id})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
