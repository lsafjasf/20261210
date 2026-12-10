package rangeconverge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
)

type BoundaryLog struct {
	file   *os.File
	writer *bufio.Writer
}

func OpenBoundaryLog(path string) (*BoundaryLog, []Boundary, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, nil, err
	}
	existing, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, nil, err
	}
	var restored []Boundary
	if len(existing) > 0 {
		scanner := bufio.NewScanner(bytes.NewReader(existing))
		scanner.Buffer(make([]byte, 1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var boundary Boundary
			if json.Unmarshal(line, &boundary) != nil {
				continue
			}
			restored = append(restored, boundary)
		}
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, err
	}
	return &BoundaryLog{
		file:   file,
		writer: bufio.NewWriterSize(file, 64*1024),
	}, restored, nil
}

func (log *BoundaryLog) Append(boundary Boundary) error {
	payload, err := json.Marshal(boundary)
	if err != nil {
		return err
	}
	if _, err := log.writer.Write(payload); err != nil {
		return err
	}
	if err := log.writer.WriteByte('\n'); err != nil {
		return err
	}
	if err := log.writer.Flush(); err != nil {
		return err
	}
	return log.file.Sync()
}

func (log *BoundaryLog) Close() error {
	if log == nil || log.file == nil {
		return nil
	}
	if err := log.writer.Flush(); err != nil {
		return err
	}
	return log.file.Close()
}
