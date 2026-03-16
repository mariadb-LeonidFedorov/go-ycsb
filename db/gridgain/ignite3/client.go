// Package ignite3 implements a minimal Apache Ignite 3 / GridGain 9 thin client
// for key-value (tuple) operations over the binary protocol.
package ignite3

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// Magic bytes sent before handshake.
var magicBytes = []byte{0x49, 0x47, 0x4E, 0x49} // "IGNI"

// Client operation codes (from ClientOp.java).
const (
	opHeartbeat    = 1
	opTablesGet    = 3
	opTableGet     = 4
	opSchemasGet   = 5
	opTupleUpsert  = 10
	opTupleGet     = 12
	opTupleDelete  = 28
	opTableGetQual = 72
	opSQLExecScript = 56
)

// Column types (from ColumnType.java).
const (
	colTypeString = 14
	colTypeInt32  = 5
)

// Client connects to an Ignite 3 / GridGain 9 node via thin client protocol.
type Client struct {
	conn    net.Conn
	br      *bufio.Reader
	mu      sync.Mutex
	reqID   int64
	closed  bool
	wbuf    []byte // reusable write buffer
	lenBuf  [4]byte
}

// Schema describes a table schema.
type Schema struct {
	Version int32
	Columns []Column
}

// Column describes a single column.
type Column struct {
	Name     string
	Type     int32
	IsKey    bool
	Nullable bool
	Index    int // position in schema
	Scale    int32
}

// ConnInfo holds connection parameters.
type ConnInfo struct {
	Host    string
	Port    int
	Timeout time.Duration
}

// Connect establishes a connection and performs the handshake.
func Connect(ci ConnInfo) (*Client, error) {
	addr := fmt.Sprintf("%s:%d", ci.Host, ci.Port)
	timeout := ci.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}

	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("ignite3: connect failed: %w", err)
	}

	c := &Client{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		wbuf: make([]byte, 0, 4096),
	}
	if err := c.handshake(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("ignite3: handshake failed: %w", err)
	}

	return c, nil
}

func (c *Client) handshake() error {
	// Send magic bytes (raw, not length-prefixed)
	if _, err := c.conn.Write(magicBytes); err != nil {
		return fmt.Errorf("failed to write magic: %w", err)
	}

	// Build handshake message with msgpack
	buf := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeInt(3)  // major
		enc.EncodeInt(0)  // minor
		enc.EncodeInt(0)  // patch
		enc.EncodeInt(2)  // CLIENT_TYPE_GENERAL
		enc.EncodeBytes([]byte{}) // features (empty bitset)
		enc.EncodeInt(0)  // extensions count (empty map)
		return nil
	})

	// Send length-prefixed handshake
	if err := c.writeFrame(buf); err != nil {
		return fmt.Errorf("failed to write handshake: %w", err)
	}

	// Read server magic bytes echo
	serverMagic := make([]byte, 4)
	if _, err := io.ReadFull(c.br, serverMagic); err != nil {
		return fmt.Errorf("failed to read server magic: %w", err)
	}
	if string(serverMagic) != "IGNI" {
		return fmt.Errorf("unexpected server magic: %x", serverMagic)
	}

	// Read handshake response
	resp, err := c.readFrame()
	if err != nil {
		return fmt.Errorf("failed to read handshake response: %w", err)
	}

	// Parse response: version (3 shorts), error (nil or object), ...
	dec := msgpack.NewDecoder(newBytesReader(resp))
	// server version: 3x int16
	for i := 0; i < 3; i++ {
		if _, err := dec.DecodeInt16(); err != nil {
			return fmt.Errorf("failed to read server version[%d]: %w", i, err)
		}
	}

	// error or nil
	code, err := dec.PeekCode()
	if err != nil {
		return fmt.Errorf("failed to peek error code: %w", err)
	}
	if code == 0xc0 { // nil
		if err := dec.DecodeNil(); err != nil {
			return fmt.Errorf("failed to decode nil: %w", err)
		}
	} else {
		// Error - read error details
		errMsg, _ := dec.DecodeString()
		return fmt.Errorf("server error during handshake: %s", errMsg)
	}

	// Skip remaining fields (idle timeout, node id, node name, cluster info, etc.)
	// We don't need them for basic KV operations
	return nil
}

// GetTableID gets table ID by name using TABLE_GET (op 4).
func (c *Client) GetTableID(tableName string) (int32, error) {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeString(tableName)
		return nil
	})

	resp, err := c.request(opTableGet, payload)
	if err != nil {
		return 0, fmt.Errorf("TABLE_GET failed: %w", err)
	}

	if len(resp) == 0 {
		return 0, fmt.Errorf("table %q not found", tableName)
	}

	dec := msgpack.NewDecoder(newBytesReader(resp))

	// Response: tableId (int) or nil if not found
	code, err := dec.PeekCode()
	if err != nil {
		return 0, fmt.Errorf("failed to peek response: %w", err)
	}
	if code == 0xc0 { // nil
		return 0, fmt.Errorf("table %q not found", tableName)
	}

	tableID, err := dec.DecodeInt32()
	if err != nil {
		return 0, fmt.Errorf("failed to read table ID: %w", err)
	}

	return tableID, nil
}

// GetSchema fetches the latest schema for a table.
func (c *Client) GetSchema(tableID int32) (*Schema, error) {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeInt32(tableID)
		enc.EncodeNil() // null = get latest schema version
		return nil
	})

	resp, err := c.request(opSchemasGet, payload)
	if err != nil {
		return nil, fmt.Errorf("SCHEMAS_GET failed: %w", err)
	}

	dec := msgpack.NewDecoder(newBytesReader(resp))

	// Number of schemas returned
	schemaCount, err := dec.DecodeInt()
	if err != nil {
		return nil, fmt.Errorf("failed to read schema count: %w", err)
	}
	if schemaCount == 0 {
		return nil, fmt.Errorf("no schemas returned for table %d", tableID)
	}

	// Read first (latest) schema
	schemaVer, err := dec.DecodeInt32()
	if err != nil {
		return nil, fmt.Errorf("failed to read schema version: %w", err)
	}

	colCount, err := dec.DecodeInt()
	if err != nil {
		return nil, fmt.Errorf("failed to read column count: %w", err)
	}

	schema := &Schema{
		Version: schemaVer,
		Columns: make([]Column, colCount),
	}

	for i := 0; i < colCount; i++ {
		// Each column: fieldCount (int) followed by flat fields
		fieldCount, err := dec.DecodeInt()
		if err != nil {
			return nil, fmt.Errorf("failed to read column field count: %w", err)
		}

		col := Column{Index: i}

		for j := 0; j < int(fieldCount); j++ {
			switch j {
			case 0: // column name
				col.Name, err = dec.DecodeString()
			case 1: // column type
				col.Type, err = dec.DecodeInt32()
			case 2: // key index (>= 0 means key column, -1 means not a key)
				var v int64
				v, err = dec.DecodeInt64()
				col.IsKey = v >= 0
			case 3: // nullable (encoded as bool)
				col.Nullable, err = dec.DecodeBool()
			case 4: // colocation (int)
				_, err = dec.DecodeInt64()
			case 5: // scale
				col.Scale, err = dec.DecodeInt32()
			case 6: // precision
				_, err = dec.DecodeInt32()
			default:
				err = dec.Skip()
			}
			if err != nil {
				return nil, fmt.Errorf("failed to read column[%d] field[%d]: %w", i, j, err)
			}
		}

		schema.Columns[i] = col
	}

	return schema, nil
}

// TupleUpsert performs a KV upsert (put) operation.
func (c *Client) TupleUpsert(tableID int32, schemaVer int32, tuple []byte) error {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeInt32(tableID)
		enc.EncodeNil()          // no transaction
		enc.EncodeInt32(schemaVer)
		// noValueSet: empty bitmask (fixext1, type 8, value 0) - written inline
		enc.Writer().Write([]byte{0xd4, 8, 0})
		// binaryTuple
		enc.EncodeBytes(tuple)
		return nil
	})

	_, err := c.request(opTupleUpsert, payload)
	return err
}

// TupleGet performs a KV get operation. Returns the binary tuple or nil if not found.
func (c *Client) TupleGet(tableID int32, schemaVer int32, keyTuple []byte) ([]byte, error) {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeInt32(tableID)
		enc.EncodeNil()          // no transaction
		enc.EncodeInt32(schemaVer)
		enc.Writer().Write([]byte{0xd4, 8, 0}) // noValueSet: empty bitmask
		enc.EncodeBytes(keyTuple)
		return nil
	})

	resp, err := c.request(opTupleGet, payload)
	if err != nil {
		return nil, err
	}

	if len(resp) == 0 {
		return nil, nil
	}

	dec := msgpack.NewDecoder(newBytesReader(resp))

	// Response: bool (exists)
	code, err := dec.PeekCode()
	if err != nil {
		return nil, fmt.Errorf("failed to peek response: %w", err)
	}

	// If it's a boolean false (0xc2) or nil — not found
	if code == 0xc2 || code == 0xc0 {
		dec.Skip()
		return nil, nil
	}

	// Skip the exists flag (true = 0xc3)
	if code == 0xc3 {
		dec.DecodeBool()
	}

	// Read schema version from response
	_, err = dec.DecodeInt32()
	if err != nil {
		return nil, fmt.Errorf("failed to read response schema version: %w", err)
	}

	// Read binary tuple
	tupleData, err := dec.DecodeBytes()
	if err != nil {
		return nil, fmt.Errorf("failed to read tuple data: %w", err)
	}

	return tupleData, nil
}

// TupleDelete performs a KV delete operation.
func (c *Client) TupleDelete(tableID int32, schemaVer int32, keyTuple []byte) (bool, error) {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeInt32(tableID)
		enc.EncodeNil()          // no transaction
		enc.EncodeInt32(schemaVer)
		enc.Writer().Write([]byte{0xd4, 8, 0}) // noValueSet: empty bitmask
		enc.EncodeBytes(keyTuple)
		return nil
	})

	resp, err := c.request(opTupleDelete, payload)
	if err != nil {
		return false, err
	}

	if len(resp) == 0 {
		return false, nil
	}

	dec := msgpack.NewDecoder(newBytesReader(resp))
	deleted, err := dec.DecodeBool()
	if err != nil {
		return false, fmt.Errorf("failed to read deleted flag: %w", err)
	}

	return deleted, nil
}

// ExecSQL executes a SQL script (DDL/DML) via SQL_EXEC_SCRIPT (op 56).
func (c *Client) ExecSQL(query string) error {
	payload := encodeMsgpack(func(enc *msgpack.Encoder) error {
		enc.EncodeNil()            // schemaName
		enc.EncodeNil()            // pageSize
		enc.EncodeNil()            // queryTimeout
		enc.EncodeNil()            // sessionTimeout
		enc.EncodeString("UTC")    // timeZone
		enc.EncodeInt(0)           // properties count = 0
		enc.EncodeBytes([]byte{})  // empty binary tuple for properties
		enc.EncodeString(query)    // SQL query
		enc.EncodeInt(0)           // 0 arguments (no binary tuple follows)
		enc.EncodeInt(0)           // observableTimestamp
		return nil
	})

	_, err := c.request(opSQLExecScript, payload)
	return err
}

// Close closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// request sends a request and reads the response payload.
func (c *Client) request(opCode int, payload []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, fmt.Errorf("connection is closed")
	}

	reqID := atomic.AddInt64(&c.reqID, 1)

	// Build frame: header(opCode + reqID) + payload into reusable wbuf
	c.wbuf = c.wbuf[:0]
	c.wbuf = encodeMsgpackTo(c.wbuf, func(enc *msgpack.Encoder) error {
		enc.EncodeInt(int64(opCode))
		enc.EncodeInt(reqID)
		return nil
	})
	c.wbuf = append(c.wbuf, payload...)

	if err := c.writeFrame(c.wbuf); err != nil {
		return nil, fmt.Errorf("failed to write request: %w", err)
	}

	// Read response
	respFrame, err := c.readFrame()
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	// Parse response header: requestId (long), flags (int)
	dec := msgpack.NewDecoder(newBytesReader(respFrame))

	respID, err := dec.DecodeInt64()
	if err != nil {
		return nil, fmt.Errorf("failed to read response ID: %w", err)
	}
	if respID != reqID {
		return nil, fmt.Errorf("response ID mismatch: expected %d, got %d", reqID, respID)
	}

	flags, err := dec.DecodeInt32()
	if err != nil {
		return nil, fmt.Errorf("failed to read flags: %w", err)
	}

	// Bit 0 (0x01) = partition assignment changed
	if flags&0x01 != 0 {
		if _, err := dec.DecodeInt64(); err != nil {
			return nil, fmt.Errorf("failed to skip partition assignment timestamp: %w", err)
		}
	}

	// Observable timestamp
	if _, err := dec.DecodeInt64(); err != nil {
		return nil, fmt.Errorf("failed to read observable timestamp: %w", err)
	}

	// Bit 2 (0x04) = error flag
	if flags&0x04 != 0 {
		return nil, c.readError(dec)
	}

	// Return remaining bytes as payload — use direct slice instead of io.ReadAll
	br := dec.Buffered()
	remaining, err := io.ReadAll(br)
	if err != nil {
		return nil, fmt.Errorf("failed to read remaining payload: %w", err)
	}

	return remaining, nil
}

func (c *Client) readError(dec *msgpack.Decoder) error {
	if err := dec.Skip(); err != nil { // traceId
		return fmt.Errorf("server error (failed to read trace ID)")
	}
	code, _ := dec.DecodeInt32()
	className, _ := dec.DecodeString()
	msg, _ := dec.DecodeString()
	return fmt.Errorf("server error %d [%s]: %s", code, className, msg)
}

// writeFrame writes a length-prefixed frame in a single syscall.
func (c *Client) writeFrame(data []byte) error {
	binary.BigEndian.PutUint32(c.lenBuf[:], uint32(len(data)))
	if _, err := c.conn.Write(c.lenBuf[:]); err != nil {
		return err
	}
	_, err := c.conn.Write(data)
	return err
}

// readFrame reads a length-prefixed frame using buffered reader.
func (c *Client) readFrame() ([]byte, error) {
	if _, err := io.ReadFull(c.br, c.lenBuf[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(c.lenBuf[:])
	if length == 0 {
		return nil, nil
	}
	if length > 16*1024*1024 {
		return nil, fmt.Errorf("frame too large: %d bytes", length)
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(c.br, data); err != nil {
		return nil, err
	}
	return data, nil
}
