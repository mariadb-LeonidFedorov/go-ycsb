package ignite3

import (
	"bytes"

	"github.com/vmihailenco/msgpack/v5"
)

// encodeMsgpack encodes using the provided function and returns raw bytes.
func encodeMsgpack(fn func(enc *msgpack.Encoder) error) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := fn(enc); err != nil {
		panic(err) // programming error
	}
	return buf.Bytes()
}

// newBytesReader wraps a byte slice for reading.
func newBytesReader(b []byte) *bytes.Reader {
	return bytes.NewReader(b)
}
