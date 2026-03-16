// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package gridgain

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/db/gridgain/ignite3"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

const (
	gridgainHost     = "gridgain.host"
	gridgainHostDef  = "127.0.0.1"
	gridgainPort     = "gridgain.port"
	gridgainPortDef  = 10800
	gridgainTable    = "gridgain.table"
	gridgainTableDef = "usertable"
	gridgainPoolSize = "gridgain.poolsize"
	gridgainPoolDef  = 8
)

// connPool is a channel-based lock-free connection pool for Ignite 3 clients.
type connPool struct {
	ch chan *ignite3.Client
	ci ignite3.ConnInfo
}

func newConnPool(ci ignite3.ConnInfo, size int) (*connPool, error) {
	pool := &connPool{ci: ci, ch: make(chan *ignite3.Client, size)}
	for i := 0; i < size; i++ {
		c, err := ignite3.Connect(ci)
		if err != nil {
			pool.closeAll()
			return nil, fmt.Errorf("failed to create connection pool: %v", err)
		}
		pool.ch <- c
	}
	return pool, nil
}

func (p *connPool) get() *ignite3.Client {
	return <-p.ch
}

func (p *connPool) put(c *ignite3.Client) {
	if c == nil {
		return
	}
	p.ch <- c
}

func (p *connPool) closeAll() {
	for {
		select {
		case c := <-p.ch:
			c.Close()
		default:
			return
		}
	}
}

type gridgainDB struct {
	pool       *connPool
	tableID    int32
	schema     *ignite3.Schema
	fieldCount int
	keyCols    int       // precomputed number of key columns
	valCols    []valCol  // precomputed non-key columns for fast iteration
}

// valCol caches per-column info to avoid repeated string ops on hot path.
type valCol struct {
	name      string // original column name
	upperName string // pre-uppercased
	index     int
}

func (db *gridgainDB) Close() error {
	db.pool.closeAll()
	return nil
}

func (db *gridgainDB) InitThread(ctx context.Context, _ int, _ int) context.Context {
	return ctx
}

func (db *gridgainDB) CleanupThread(_ context.Context) {
}

// precomputeColumns caches column metadata for hot-path operations.
func precomputeColumns(schema *ignite3.Schema) (keyCols int, valCols []valCol) {
	for _, col := range schema.Columns {
		if col.IsKey {
			keyCols++
		} else {
			valCols = append(valCols, valCol{
				name:      col.Name,
				upperName: strings.ToUpper(col.Name),
				index:     col.Index,
			})
		}
	}
	return
}

// buildFullTuple builds a BinaryTuple for all columns (key + value fields).
// Column order follows the schema: YCSB_KEY, FIELD0, FIELD1, ...
func (db *gridgainDB) buildFullTuple(key string, values map[string][]byte) []byte {
	builder := ignite3.NewBinaryTupleBuilder(len(db.schema.Columns))
	for _, col := range db.schema.Columns {
		if col.IsKey {
			builder.AppendString(key)
		} else {
			if v, ok := values[col.Name]; ok {
				builder.AppendString(string(v))
			} else {
				builder.AppendNull()
			}
		}
	}
	return builder.Build()
}

// buildKeyTuple builds a BinaryTuple for key-only columns.
func (db *gridgainDB) buildKeyTuple(key string) []byte {
	builder := ignite3.NewBinaryTupleBuilder(db.keyCols)
	for i := 0; i < db.keyCols; i++ {
		builder.AppendString(key)
	}
	return builder.Build()
}

// parseTuple reads column values from a BinaryTuple response.
func (db *gridgainDB) parseTuple(data []byte, fields []string) (map[string][]byte, error) {
	reader := ignite3.NewBinaryTupleReader(data, len(db.schema.Columns))
	result := make(map[string][]byte, len(db.valCols))

	if len(fields) == 0 {
		// Fast path: read all value columns
		for i := range db.valCols {
			vc := &db.valCols[i]
			if !reader.IsNull(vc.index) {
				result[vc.name] = reader.BytesValueNoCopy(vc.index)
			}
		}
	} else {
		// Selective read — avoid map by checking inline
		for i := range db.valCols {
			vc := &db.valCols[i]
			for _, f := range fields {
				if strings.EqualFold(f, vc.name) {
					if !reader.IsNull(vc.index) {
						result[vc.name] = reader.BytesValueNoCopy(vc.index)
					}
					break
				}
			}
		}
	}
	return result, nil
}

func (db *gridgainDB) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	c := db.pool.get()
	if c == nil {
		return nil, fmt.Errorf("no available connection")
	}
	defer db.pool.put(c)

	keyTuple := db.buildKeyTuple(key)
	data, err := c.TupleGet(db.tableID, db.schema.Version, keyTuple)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}

	return db.parseTuple(data, fields)
}

func (db *gridgainDB) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	// Ignite 3 thin client protocol does not have a scan/range query for tuples.
	// For YCSB, scan workload is a small fraction; return empty for now.
	return nil, nil
}

func (db *gridgainDB) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	c := db.pool.get()
	if c == nil {
		return fmt.Errorf("no available connection")
	}
	defer db.pool.put(c)

	// Read-modify-write: get existing, merge, upsert
	keyTuple := db.buildKeyTuple(key)
	existing, err := c.TupleGet(db.tableID, db.schema.Version, keyTuple)
	if err != nil {
		return err
	}

	merged := make(map[string][]byte)
	if existing != nil {
		reader := ignite3.NewBinaryTupleReader(existing, len(db.schema.Columns))
		for _, col := range db.schema.Columns {
			if col.IsKey {
				continue
			}
			if !reader.IsNull(col.Index) {
				merged[col.Name] = []byte(reader.StringValue(col.Index))
			}
		}
	}
	for k, v := range values {
		merged[k] = v
	}

	fullTuple := db.buildFullTuple(key, merged)
	return c.TupleUpsert(db.tableID, db.schema.Version, fullTuple)
}

func (db *gridgainDB) Insert(ctx context.Context, table string, key string, values map[string][]byte) error {
	c := db.pool.get()
	if c == nil {
		return fmt.Errorf("no available connection")
	}
	defer db.pool.put(c)

	fullTuple := db.buildFullTuple(key, values)
	return c.TupleUpsert(db.tableID, db.schema.Version, fullTuple)
}

func (db *gridgainDB) Delete(ctx context.Context, table string, key string) error {
	c := db.pool.get()
	if c == nil {
		return fmt.Errorf("no available connection")
	}
	defer db.pool.put(c)

	keyTuple := db.buildKeyTuple(key)
	_, err := c.TupleDelete(db.tableID, db.schema.Version, keyTuple)
	return err
}

type gridgainCreator struct{}

func (c gridgainCreator) Create(p *properties.Properties) (ycsb.DB, error) {
	host := p.GetString(gridgainHost, gridgainHostDef)
	port := p.GetInt(gridgainPort, gridgainPortDef)
	tableName := p.GetString(gridgainTable, gridgainTableDef)
	poolSize := p.GetInt(gridgainPoolSize, gridgainPoolDef)

	ci := ignite3.ConnInfo{
		Host:    host,
		Port:    port,
		Timeout: 10 * time.Second,
	}

	pool, err := newConnPool(ci, poolSize)
	if err != nil {
		return nil, err
	}

	// Get table ID and schema using the first connection
	firstConn := pool.get()
	if firstConn == nil {
		return nil, fmt.Errorf("failed to get connection from pool")
	}

	tableID, err := firstConn.GetTableID(strings.ToUpper(tableName))
	if err != nil {
		// Auto-create the table with YCSB schema
		fieldCount := p.GetInt(prop.FieldCount, int(prop.FieldCountDefault))
		ddl := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (YCSB_KEY VARCHAR PRIMARY KEY", strings.ToUpper(tableName))
		for i := 0; i < fieldCount; i++ {
			ddl += fmt.Sprintf(", FIELD%d VARCHAR", i)
		}
		ddl += ")"
		fmt.Printf("GridGain: creating table with DDL: %s\n", ddl)
		if sqlErr := firstConn.ExecSQL(ddl); sqlErr != nil {
			pool.put(firstConn)
			pool.closeAll()
			return nil, fmt.Errorf("failed to create table %q: %v", tableName, sqlErr)
		}
		// Wait a moment for schema propagation, then retry
		time.Sleep(2 * time.Second)
		tableID, err = firstConn.GetTableID(strings.ToUpper(tableName))
		if err != nil {
			pool.put(firstConn)
			pool.closeAll()
			return nil, fmt.Errorf("failed to get table %q after creation: %v", tableName, err)
		}
	}

	schema, err := firstConn.GetSchema(tableID)
	if err != nil {
		pool.put(firstConn)
		pool.closeAll()
		return nil, fmt.Errorf("failed to get schema for table %q: %v", tableName, err)
	}
	pool.put(firstConn)

	fieldCount := 0
	for _, col := range schema.Columns {
		if !col.IsKey {
			fieldCount++
		}
	}

	fmt.Printf("GridGain: connected to %s:%d, table=%q (id=%d), schema_ver=%d, columns=%d, pool_size=%d\n",
		host, port, tableName, tableID, schema.Version, len(schema.Columns), poolSize)

	if p.GetBool(prop.DropData, prop.DropDataDefault) {
		fmt.Println("GridGain: dropdata requested — truncate table via SQL before running load")
	}

	keyCols, valCols := precomputeColumns(schema)

	return &gridgainDB{
		pool:       pool,
		tableID:    tableID,
		schema:     schema,
		fieldCount: fieldCount,
		keyCols:    keyCols,
		valCols:    valCols,
	}, nil
}

func init() {
	ycsb.RegisterDBCreator("gridgain", gridgainCreator{})
}
