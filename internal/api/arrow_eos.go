package api

import (
	"io"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// eosMessageReader distinguishes a real Arrow IPC end-of-stream marker (both modern 8-byte and legacy 4-byte forms,
// for which arrow-go returns bare io.EOF) from a stream cut off at a message boundary (wrapped io.EOF).
type eosMessageReader struct {
	ipc.MessageReader
	sawEOS atomic.Bool
}

func (r *eosMessageReader) Message() (*ipc.Message, error) {
	msg, err := r.MessageReader.Message()
	if err == io.EOF {
		r.sawEOS.Store(true)
	}
	return msg, err
}
