package api

import (
	"net/http"
	"strconv"

	"snapstore/store"
)

func (server *Server) health(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (server *Server) stats(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, server.db.Stats())
}

func (server *Server) compact(writer http.ResponseWriter, request *http.Request) {
	if _, err := server.db.Compact(request.Context()); err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, server.db.Stats())
}

func (server *Server) putKey(writer http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	value, err := readValue(request)
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: err.Error()})
		return
	}
	record, err := server.db.Put(key, value)
	if err != nil {
		writeError(writer, err)
		return
	}
	writer.Header().Set("X-Key-Sequence", strconv.FormatUint(record.Sequence, 10))
	writeJSON(writer, http.StatusOK, recordDTO(record))
}

func (server *Server) getKey(writer http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	record, err := server.db.Get(key)
	if err != nil {
		writeError(writer, err)
		return
	}
	writer.Header().Set("X-Key-Sequence", strconv.FormatUint(record.Sequence, 10))
	writeJSON(writer, http.StatusOK, recordDTO(record))
}

func (server *Server) deleteKey(writer http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	record, err := server.db.Delete(key)
	if err != nil {
		writeError(writer, err)
		return
	}
	writer.Header().Set("X-Key-Sequence", strconv.FormatUint(record.Sequence, 10))
	writeJSON(writer, http.StatusOK, recordDTO(record))
}

func (server *Server) createSnapshot(writer http.ResponseWriter, request *http.Request) {
	ttl, err := parseTTL(request.URL.Query().Get("ttl"))
	if err != nil {
		writeJSON(writer, http.StatusBadRequest, errorResponse{Error: "invalid_request", Message: err.Error()})
		return
	}
	snapshot, err := server.db.NewSnapshotWithTTL(ttl)
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusCreated, snapshot.Info())
}

func (server *Server) getSnapshot(writer http.ResponseWriter, request *http.Request) {
	snapshot, err := server.db.SnapshotByID(request.PathValue("id"))
	if err != nil {
		writeError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, snapshot.Info())
}

func (server *Server) closeSnapshot(writer http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	if _, err := server.db.SnapshotByID(id); err != nil {
		writeError(writer, err)
		return
	}
	server.db.CloseSnapshot(id)
	writeJSON(writer, http.StatusOK, map[string]any{"closed": true, "snapshot_id": id})
}

func (server *Server) expireSnapshot(writer http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	if _, err := server.db.SnapshotByID(id); err != nil {
		writeError(writer, err)
		return
	}
	server.db.ExpireSnapshot(id)
	writeJSON(writer, http.StatusOK, map[string]any{"expired": true, "snapshot_id": id})
}

func (server *Server) scanSnapshot(writer http.ResponseWriter, request *http.Request) {
	snapshot, err := server.db.SnapshotByID(request.PathValue("id"))
	if err != nil {
		writeError(writer, err)
		return
	}

	query := request.URL.Query()
	options := store.ScanOptions{
		Start:  query.Get("start"),
		End:    query.Get("end"),
		Prefix: query.Get("prefix"),
	}
	if rawLimit := query.Get("limit"); rawLimit != "" {
		limit, parseErr := strconv.Atoi(rawLimit)
		if parseErr != nil || limit < 0 {
			writeJSON(writer, http.StatusBadRequest, errorResponse{
				Error:   "invalid_request",
				Message: "limit must be a non-negative integer",
			})
			return
		}
		options.Limit = limit
	}

	result, err := snapshot.Scan(options)
	if err != nil {
		writeError(writer, err)
		return
	}

	records := make([]recordResponse, 0, len(result.Records))
	for _, record := range result.Records {
		records = append(records, recordDTO(record))
	}
	writer.Header().Set("X-Snapshot-Sequence", strconv.FormatUint(snapshot.Sequence(), 10))
	writeJSON(writer, http.StatusOK, scanResponse{
		SnapshotID: snapshot.ID(),
		Sequence:   snapshot.Sequence(),
		Count:      len(records),
		Records:    records,
		Start:      result.Start,
		End:        result.End,
		Prefix:     result.Prefix,
		Limit:      result.Limit,
		Truncated:  result.Truncated,
	})
}

func (server *Server) getSnapshotKey(writer http.ResponseWriter, request *http.Request) {
	snapshot, err := server.db.SnapshotByID(request.PathValue("id"))
	if err != nil {
		writeError(writer, err)
		return
	}
	record, err := snapshot.Get(request.PathValue("key"))
	if err != nil {
		writeError(writer, err)
		return
	}
	writer.Header().Set("X-Key-Sequence", strconv.FormatUint(record.Sequence, 10))
	writer.Header().Set("X-Snapshot-Sequence", strconv.FormatUint(snapshot.Sequence(), 10))
	writeJSON(writer, http.StatusOK, recordDTO(record))
}
