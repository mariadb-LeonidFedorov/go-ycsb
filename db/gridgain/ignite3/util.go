package ignite3

import (
	"bytes"
	"sync"

	"github.com/vmihailenco/msgpack/v5"
)

var bufPool = sync.Pool{
	New: func() interface{} {
		return bytes.NewBuffer(make([]byte, 0, 256))
	},
}

// encodeMsgpack encodes using the provided function and returns raw bytes.
func encodeMsgpack(fn func(enc *msgpack.Encoder) error) []byte {
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := msgpack.NewEncoder(buf)
	enc.UseCompactInts(true)
	if err := fn(enc); err != nil {
		panic(err) // programming error
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	bufPool.Put(buf)
	return out
}

// encodeMsgpackTo encodes directly into dst, appending and returning the result.
func encodeMsgpackTo(dst []byte, fn func(enc *msgpack.Encoder) error) []byte {
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := msgpack.NewEncoder(buf)
	enc.UseCompactInts(true)
	if err := fn(enc); err != nil {
		panic(err)
	}
	dst = append(dst, buf.Bytes()...)
	bufPool.Put(buf)
	return dst
}

// newBytesReader wraps a byte slice for reading.
func newBytesReader(b []byte) *bytes.Reader {
	return bytes.NewReader(b)
}
