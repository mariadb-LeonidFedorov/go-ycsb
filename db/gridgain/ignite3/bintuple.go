package ignite3

import (
	"encoding/binary"
	"math"
)

// BinaryTuple format:
// [1 byte header] [offset table: N entries] [values]
//
// Header flags (bits 0-1): offset entry size (0=1byte, 1=2bytes, 2=4bytes)
// Offset table: each entry is the cumulative end offset of the value area for that element.
// NULL value: same offset as previous element (zero-length entry).
// Strings: raw UTF-8 bytes.

// BinaryTupleBuilder builds a BinaryTuple.
type BinaryTupleBuilder struct {
	numElements int
	values      [][]byte // raw value bytes per element, nil = NULL
}

// NewBinaryTupleBuilder creates a new builder for n elements.
func NewBinaryTupleBuilder(numElements int) *BinaryTupleBuilder {
	return &BinaryTupleBuilder{
		numElements: numElements,
		values:      make([][]byte, 0, numElements),
	}
}

// AppendNull appends a NULL value.
func (b *BinaryTupleBuilder) AppendNull() {
	b.values = append(b.values, nil)
}

// AppendString appends a string value.
func (b *BinaryTupleBuilder) AppendString(s string) {
	b.values = append(b.values, []byte(s))
}

// AppendBytes appends raw bytes.
func (b *BinaryTupleBuilder) AppendBytes(v []byte) {
	b.values = append(b.values, v)
}

// Build produces the final binary tuple bytes.
func (b *BinaryTupleBuilder) Build() []byte {
	// Calculate total value size to determine offset entry size
	totalSize := 0
	for _, v := range b.values {
		if v != nil {
			totalSize += len(v)
		}
	}

	var entrySize int
	var flags byte
	if totalSize <= 0xff {
		entrySize = 1
		flags = 0b00
	} else if totalSize <= 0xffff {
		entrySize = 2
		flags = 0b01
	} else {
		entrySize = 4
		flags = 0b10
	}

	// Check for NULLs — set null map flag if needed
	hasNull := false
	for _, v := range b.values {
		if v == nil {
			hasNull = true
			break
		}
	}

	// Calculate null map size
	nullMapSize := 0
	if hasNull {
		flags |= 0b100 // This isn't quite right for BinaryTuple - nulls are indicated by zero-length entries
		// Actually in BinaryTuple, NULL is just a zero-length value (offset == previous offset)
		// There's no separate null bitmap in BinaryTuple itself.
		// The null bitmap (noValueSet) is sent separately via msgpack before the BinaryTuple.
		flags &^= 0b100 // clear - no null flag in tuple header
	}
	_ = nullMapSize

	// Build: header + offset table + values
	headerSize := 1
	offsetTableSize := entrySize * b.numElements
	buf := make([]byte, headerSize+offsetTableSize+totalSize)

	buf[0] = flags

	// Fill offset table and values
	offset := 0
	valStart := headerSize + offsetTableSize
	for i, v := range b.values {
		if v != nil {
			copy(buf[valStart+offset:], v)
			offset += len(v)
		}
		// Write cumulative offset
		tablePos := headerSize + i*entrySize
		switch entrySize {
		case 1:
			buf[tablePos] = byte(offset)
		case 2:
			binary.LittleEndian.PutUint16(buf[tablePos:], uint16(offset))
		case 4:
			binary.LittleEndian.PutUint32(buf[tablePos:], uint32(offset))
		}
	}

	return buf
}

// BinaryTupleReader reads values from a BinaryTuple.
type BinaryTupleReader struct {
	data        []byte
	numElements int
	entrySize   int
	valueBase   int
}

// NewBinaryTupleReader creates a reader for the given data with the specified number of elements.
func NewBinaryTupleReader(data []byte, numElements int) *BinaryTupleReader {
	if len(data) == 0 {
		return &BinaryTupleReader{data: data, numElements: numElements}
	}

	flags := data[0]
	entrySize := 1 << (flags & 0b11)
	valueBase := 1 + entrySize*numElements

	return &BinaryTupleReader{
		data:        data,
		numElements: numElements,
		entrySize:   entrySize,
		valueBase:   valueBase,
	}
}

// IsNull returns true if element at index is NULL.
func (r *BinaryTupleReader) IsNull(index int) bool {
	if index < 0 || index >= r.numElements || len(r.data) == 0 {
		return true
	}

	begin, end := r.valueRange(index)
	return begin == end
}

// StringValue reads a string value at the given index.
func (r *BinaryTupleReader) StringValue(index int) string {
	begin, end := r.valueRange(index)
	if begin == end {
		return ""
	}
	return string(r.data[r.valueBase+begin : r.valueBase+end])
}

// BytesValue reads raw bytes at the given index (copies data).
func (r *BinaryTupleReader) BytesValue(index int) []byte {
	begin, end := r.valueRange(index)
	if begin == end {
		return nil
	}
	result := make([]byte, end-begin)
	copy(result, r.data[r.valueBase+begin:r.valueBase+end])
	return result
}

// BytesValueNoCopy returns a direct slice into the underlying data (zero-copy).
// The returned slice is only valid while the reader's data is alive.
func (r *BinaryTupleReader) BytesValueNoCopy(index int) []byte {
	begin, end := r.valueRange(index)
	if begin == end {
		return nil
	}
	return r.data[r.valueBase+begin : r.valueBase+end]
}

// valueRange returns [begin, end) offsets into the value area for the given element.
func (r *BinaryTupleReader) valueRange(index int) (int, int) {
	begin := 0
	if index > 0 {
		begin = r.readOffset(index - 1)
	}
	end := r.readOffset(index)
	return begin, end
}

func (r *BinaryTupleReader) readOffset(index int) int {
	pos := 1 + index*r.entrySize
	switch r.entrySize {
	case 1:
		return int(r.data[pos])
	case 2:
		return int(binary.LittleEndian.Uint16(r.data[pos:]))
	case 4:
		return int(binary.LittleEndian.Uint32(r.data[pos:]))
	}
	return 0
}

// Int32Value reads an int32 value at the given index (variable-length encoding).
func (r *BinaryTupleReader) Int32Value(index int) int32 {
	begin, end := r.valueRange(index)
	size := end - begin
	if size == 0 {
		return 0
	}
	off := r.valueBase + begin
	switch size {
	case 1:
		return int32(int8(r.data[off]))
	case 2:
		return int32(int16(binary.LittleEndian.Uint16(r.data[off:])))
	case 4:
		return int32(binary.LittleEndian.Uint32(r.data[off:]))
	}
	return 0
}

// Float64Value reads a float64 value at the given index.
func (r *BinaryTupleReader) Float64Value(index int) float64 {
	begin, end := r.valueRange(index)
	size := end - begin
	if size == 0 {
		return 0
	}
	off := r.valueBase + begin
	switch size {
	case 4:
		bits := binary.LittleEndian.Uint32(r.data[off:])
		return float64(math.Float32frombits(bits))
	case 8:
		bits := binary.LittleEndian.Uint64(r.data[off:])
		return math.Float64frombits(bits)
	}
	return 0
}
