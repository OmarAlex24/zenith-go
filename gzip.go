package zenith

import (
	"bytes"
	"compress/gzip"
)

// gzipBytes is the shared standard-library compressor for SDK request bodies.
func gzipBytes(payload []byte) ([]byte, error) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(payload); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return compressed.Bytes(), nil
}
