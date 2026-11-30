package lmd

import (
	"fmt"
	"slices"

	"github.com/willabides/rjson"
)

// deltaChunkRows is the maximum number of rows which are staged before they are written to the table.
const deltaChunkRows = 1000

// deltaPlan describes how the dynamic columns of a table are staged.
type deltaPlan struct {
	cols           ColumnList
	slot           []int // position of the column in the staging list of its type
	n8             int   // number of staged values per row and type
	n64            int
	nFloat         int
	nStr           int
	nStrs          int
	nLarge         int
	offset         int // number of leading primary key values
	lastCheckCol   int // position in cols or -1
	lastUpdateCol  int
	lastCheckData  int // index in the row data or -1
	lastUpdateData int
}

// newDeltaPlan returns the staging plan for the dynamic columns of the store or nil if they cannot be staged.
func newDeltaPlan(store *DataStore, offset int) *deltaPlan {
	plan := &deltaPlan{
		cols:   store.dynamicColumnCache,
		slot:   make([]int, len(store.dynamicColumnCache)),
		offset: offset,
	}
	for colIdx, col := range plan.cols {
		switch col.DataType {
		case IntCol:
			plan.slot[colIdx], plan.n8 = plan.n8, plan.n8+1
		case Int64Col:
			plan.slot[colIdx], plan.n64 = plan.n64, plan.n64+1
		case FloatCol:
			plan.slot[colIdx], plan.nFloat = plan.nFloat, plan.nFloat+1
		case StringCol:
			plan.slot[colIdx], plan.nStr = plan.nStr, plan.nStr+1
		case StringListCol:
			plan.slot[colIdx], plan.nStrs = plan.nStrs, plan.nStrs+1
		case StringLargeCol:
			plan.slot[colIdx], plan.nLarge = plan.nLarge, plan.nLarge+1
		default:
			return nil
		}
	}

	var ok bool
	if plan.lastCheckData, plan.lastCheckCol, ok = plan.updateColumn(store, "last_check"); !ok {
		return nil
	}
	if plan.lastUpdateData, plan.lastUpdateCol, ok = plan.updateColumn(store, "last_update"); !ok {
		return nil
	}

	return plan
}

// updateColumn returns the data index and the position in the dynamic columns of an update column.
func (plan *deltaPlan) updateColumn(store *DataStore, name string) (dataIdx, colIdx int, ok bool) {
	dataIdx, resIdx := store.getUpdateColumn(name, plan.offset)
	if resIdx < 0 {
		return -1, -1, true
	}
	colIdx = resIdx - plan.offset
	if colIdx < 0 || colIdx >= len(plan.cols) {
		return -1, -1, false
	}

	return dataIdx, colIdx, true
}

// stagedRow is a row which is going to be updated.
type stagedRow struct {
	row  *DataRow
	full bool // update all columns, otherwise only numeric ones
}

// deltaBatch holds the typed values of rows which have been read but are not yet written to the table.
// Values are stored in one list per type, the values of a row are next to each other.
type deltaBatch struct {
	plan  *deltaPlan
	rows  []stagedRow
	i8    []int8
	i64   []int64
	flt   []float64
	str   []string
	strs  [][]string
	large []StringContainer
	base  [6]int // start of the current row in the lists
}

// beginRow drops uncommitted values and makes room for the next row.
func (b *deltaBatch) beginRow() {
	plan := b.plan
	numRows := len(b.rows)
	b.base = [6]int{numRows * plan.n8, numRows * plan.n64, numRows * plan.nFloat, numRows * plan.nStr, numRows * plan.nStrs, numRows * plan.nLarge}
	b.i8 = resetStaged(b.i8, b.base[0], plan.n8)
	b.i64 = resetStaged(b.i64, b.base[1], plan.n64)
	b.flt = resetStaged(b.flt, b.base[2], plan.nFloat)
	b.str = resetStaged(b.str, b.base[3], plan.nStr)
	b.strs = resetStaged(b.strs, b.base[4], plan.nStrs)
	b.large = resetStaged(b.large, b.base[5], plan.nLarge)
}

// resetStaged returns the list with a new zeroed row of size n at position start.
func resetStaged[T any](list []T, start, size int) []T {
	list = slices.Grow(list[:start], size)[:start+size]
	clear(list[start:])

	return list
}

// stage stores the value of the dynamic column in the current row.
func (b *deltaBatch) stage(colIdx int, col *Column, cellValue *cell) {
	slot := b.plan.slot[colIdx]
	switch col.DataType {
	case IntCol:
		b.i8[b.base[0]+slot] = cellValue.i8
	case Int64Col:
		b.i64[b.base[1]+slot] = cellValue.i
	case FloatCol:
		b.flt[b.base[2]+slot] = cellValue.f
	case StringCol:
		b.str[b.base[3]+slot] = cellValue.s
	case StringListCol:
		b.strs[b.base[4]+slot] = cellValue.strs
	case StringLargeCol:
		b.large[b.base[5]+slot] = cellValue.large
	default:
		log.Panicf("unsupported column %s (type %d) in delta update", col.Name, col.DataType)
	}
}

// commit adds the current row to the batch.
func (b *deltaBatch) commit(row *DataRow, full bool) {
	b.rows = append(b.rows, stagedRow{row: row, full: full})
}

// apply writes all staged rows to the data rows, the table must be write locked.
func (b *deltaBatch) apply(now float64) {
	plan := b.plan
	for rowIdx := range b.rows {
		staged := &b.rows[rowIdx]
		row := staged.row
		for colIdx, col := range plan.cols {
			idx := col.Index
			slot := plan.slot[colIdx]
			switch col.DataType {
			case IntCol:
				row.dataInt[idx] = b.i8[rowIdx*plan.n8+slot]
			case Int64Col:
				row.dataInt64[idx] = b.i64[rowIdx*plan.n64+slot]
			case FloatCol:
				row.dataFloat[idx] = b.flt[rowIdx*plan.nFloat+slot]
			case StringCol:
				if staged.full {
					row.dataString[idx] = b.str[rowIdx*plan.nStr+slot]
				}
			case StringListCol:
				if staged.full {
					row.dataStringList[idx] = b.strs[rowIdx*plan.nStrs+slot]
				}
			case StringLargeCol:
				if staged.full {
					row.dataStringLarge[idx] = b.large[rowIdx*plan.nLarge+slot]
				}
			default:
				// not staged
			}
		}
		row.lastUpdate = now
	}
}

// clear removes all rows and drops the references of the staged values.
func (b *deltaBatch) clear() {
	b.rows = b.rows[:0]
	clear(b.str)
	clear(b.strs)
	clear(b.large)
	b.i8 = b.i8[:0]
	b.i64 = b.i64[:0]
	b.flt = b.flt[:0]
	b.str = b.str[:0]
	b.strs = b.strs[:0]
	b.large = b.large[:0]
}

// deltaRowKind is the result of parsing a delta row.
type deltaRowKind uint8

const (
	deltaRowSkip      deltaRowKind = iota // nothing changed
	deltaRowUpdate                        // row has been staged
	deltaRowUnknown                       // no such row in the table
	deltaRowBadLength                     // unexpected number of values
)

// deltaRow is the result of ParseRow, it is owned by the parser and only valid until the next row is parsed.
type deltaRow struct {
	row        *DataRow
	kind       deltaRowKind
	full       bool
	numValues  int
	lastUpdate float64
}

// deferredValue is the position of a value in the row which is only read if the row is fully updated.
type deferredValue struct {
	off int
}

// deltaRowParser parses rows of delta updates into a batch of typed values.
// It finds the data row by the leading primary key values and decides how it has to be updated.
type deltaRowParser struct {
	dec      *valueDecoder
	store    *DataStore
	plan     *deltaPlan
	row      *DataRow // data row of the current row
	handler  rjson.ArrayValueHandlerFunc
	deferred []deferredValue
	rowData  []byte
	keys     [2][]byte
	result   deltaRow
	batch    *deltaBatch
	rowBuf   rjson.Buffer
	cell     cell
	idx      int
}

func newDeltaRowParser(store *DataStore, plan *deltaPlan) *deltaRowParser {
	parser := &deltaRowParser{
		dec:      newValueDecoder(0),
		store:    store,
		plan:     plan,
		deferred: make([]deferredValue, len(plan.cols)),
	}
	if batch, ok := store.deltaBatches.Get().(*deltaBatch); ok {
		parser.batch = batch
	} else {
		parser.batch = &deltaBatch{}
	}
	parser.batch.plan = plan
	parser.handler = parser.handleValue

	return parser
}

// release gives the staging lists back to the store, the parser cannot be used afterwards.
func (p *deltaRowParser) release() {
	p.batch.clear()
	p.store.deltaBatches.Put(p.batch)
	p.batch = nil
}

func (p *deltaRowParser) ParseRow(data []byte) (row any, numBytes int, err error) {
	p.batch.beginRow()
	p.rowData = data
	p.idx = 0
	p.row = nil
	numBytes, err = rjson.HandleArrayValues(data, p.handler, &p.rowBuf)
	if err != nil {
		return nil, numBytes, err
	}

	plan := p.plan
	res := &p.result
	*res = deltaRow{row: p.row, numValues: p.idx}
	switch {
	case p.idx != plan.offset+len(plan.cols):
		res.kind = deltaRowBadLength
	case p.row == nil:
		res.kind = deltaRowUnknown
	default:
		var lastCheck int64
		var lastUpdate float64
		if plan.lastCheckCol >= 0 {
			lastCheck = p.batch.i64[p.batch.base[1]+plan.slot[plan.lastCheckCol]]
		}
		if plan.lastUpdateCol >= 0 {
			lastUpdate = p.batch.flt[p.batch.base[2]+plan.slot[plan.lastUpdateCol]]
		}
		skip, full := deltaUpdateMode(p.row, plan.lastCheckData, plan.lastUpdateData, lastCheck, lastUpdate)
		if skip {
			break
		}
		res.kind = deltaRowUpdate
		res.full = full
		res.lastUpdate = lastUpdate
		if full {
			var off int
			if off, err = p.readDeferred(); err != nil {
				return nil, off, err
			}
		}
	}

	return res, numBytes, nil
}

// readDeferred reads the values which are only required for full updates, it returns the position of the failed value.
func (p *deltaRowParser) readDeferred() (int, error) {
	for colIdx, col := range p.plan.cols {
		switch col.DataType {
		case StringCol, StringListCol, StringLargeCol:
			off := p.deferred[colIdx].off
			n, err := p.dec.decode(p.rowData[off:], col, -1, &p.cell)
			if err != nil {
				return off + n, err
			}
			p.batch.stage(colIdx, col, &p.cell)
		default:
			// numeric values are staged already
		}
	}

	return 0, nil
}

func (p *deltaRowParser) handleValue(data []byte) (int, error) {
	idx := p.idx
	p.idx++
	plan := p.plan

	if idx < plan.offset {
		return p.readKey(data, idx)
	}

	colIdx := idx - plan.offset
	if colIdx >= len(plan.cols) {
		return p.dec.skip(data)
	}

	col := plan.cols[colIdx]
	switch col.DataType {
	case StringCol, StringListCol, StringLargeCol:
		p.deferred[colIdx].off = len(p.rowData) - len(data)

		return p.dec.skip(data)
	default:
		used, err := p.dec.decode(data, col, -1, &p.cell)
		if err != nil {
			return used, err
		}
		p.batch.stage(colIdx, col, &p.cell)

		return used, nil
	}
}

// readKey reads a primary key value and finds the data row after the last one.
func (p *deltaRowParser) readKey(data []byte, idx int) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	var used int
	if tkn == rjson.StringType {
		var key []byte
		key, used, err = p.dec.readString(data[pos:])
		if err != nil {
			return pos + used, err
		}
		p.keys[idx] = append(p.keys[idx][:0], key...)
	} else {
		var generic any
		generic, used, err = p.dec.reader.ReadValue(data[pos:])
		if err != nil {
			return pos + used, err
		}
		p.keys[idx] = append(p.keys[idx][:0], interface2stringNoDedup(generic)...)
	}

	if idx == p.plan.offset-1 {
		p.row = p.findRow()
	}

	return pos + used, nil
}

func (p *deltaRowParser) findRow() *DataRow {
	switch p.plan.offset {
	case 1:
		return p.store.index[string(p.keys[0])]
	case 2:
		return p.store.index2[string(p.keys[0])][string(p.keys[1])]
	default:
		return nil
	}
}

// err returns the error for a row which cannot be updated.
func (p *deltaRowParser) err(res *deltaRow) error {
	table := p.store.table.name.String()
	switch res.kind {
	case deltaRowUnknown:
		switch p.plan.offset {
		case 1:
			return fmt.Errorf("cannot update host, no host named '%s' found", p.keys[0])
		default:
			return fmt.Errorf("cannot update service, no service named '%s' - '%s' found", p.keys[0], p.keys[1])
		}
	case deltaRowBadLength:
		return fmt.Errorf("table %s update failed, data size mismatch, expected %d columns and got %d", table, len(p.plan.cols), res.numValues)
	default:
		return nil
	}
}

// deltaUpdateMode returns if a row can be skipped or has to be fully updated. Rows which are not skipped
// and not fully updated only get their numeric columns updated.
// The last check and last update indexes are the data indexes of the columns or -1 if they are not available.
func deltaUpdateMode(row *DataRow, lastCheckIdx, lastUpdateIdx int, lastCheck int64, lastUpdate float64) (skip, full bool) {
	switch {
	case lastUpdateIdx >= 0 && lastCheckIdx >= 0:
		switch {
		case lastUpdate != row.dataFloat[lastUpdateIdx]:
			// last_update has changed -> always do a full update
			return false, true
		case lastCheck != row.dataInt64[lastCheckIdx]:
			// last_check has changed -> always do a full update
			return false, true
		default:
			// check both, last_check and last_update to catch up very fast checks which finish within the same second
			return true, false
		}
	case lastUpdateIdx >= 0:
		// if there is only a last_update column, we simply trust the core if an update is required
		if lastUpdate <= row.dataFloat[lastUpdateIdx] {
			return true, false
		}

		return false, true
	case lastCheckIdx < 0:
		// no last_check column and no last_update -> always do a full update
		return false, true
	case lastCheck != row.dataInt64[lastCheckIdx]:
		// compare last check date and do a full update only if last check has changed
		return false, true
	}

	return false, false
}
