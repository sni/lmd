package lmd

import (
	"unique"

	"github.com/willabides/rjson"
)

// RowParser parses a single json row from the front of data.
type RowParser interface {
	// ParseRow returns the parsed row and the number of bytes used. The row must not reference data.
	ParseRow(data []byte) (row any, n int, err error)
}

// anyRowParser parses rows into generic []any slices.
type anyRowParser struct {
	reader rjson.ValueReader
}

func (p *anyRowParser) ParseRow(data []byte) (row any, n int, err error) {
	var values []any
	values, n, err = p.reader.ReadArray(data)
	if err != nil {
		return nil, n, err
	}

	return values, n, nil
}

// cell holds a single converted column value, only the field matching the column type is used.
type cell struct {
	large   StringContainer
	s       string
	strs    []string
	ints    []int64
	members []ServiceMember
	anyList []any
	i       int64
	f       float64
	i8      int8
}

// fromAny converts a generic value into the column type.
func (c *cell) fromAny(col *Column, val any) {
	switch col.DataType {
	case StringCol:
		c.s = interface2stringValue(val)
	case StringListCol:
		c.strs = interface2stringList(val, col.SortedList)
	case StringLargeCol:
		c.large = interface2stringLargeValue(val)
	case IntCol:
		c.i8 = interface2int8(val)
	case Int64Col:
		c.i = interface2int64(val)
	case Int64ListCol:
		c.ints = interface2int64list(val)
	case FloatCol:
		c.f = interface2float64(val)
	case ServiceMemberListCol:
		c.members = interface2serviceMemberList(val)
	case InterfaceListCol:
		c.anyList = interface2interfaceList(val)
	default:
		log.Panicf("unsupported column %s (type %d) in table %s", col.Name, col.DataType, col.Table.name.String())
	}
}

// setCell stores the cell value in the matching column of this row.
func (d *DataRow) setCell(col *Column, c *cell) {
	idx := col.Index
	if idx < 0 {
		log.Panicf("%s: tried to update bad column, index %d - %s", d.dataStore.table.name.String(), idx, col.Name)
	}
	switch col.DataType {
	case StringCol:
		d.dataString[idx] = c.s
	case StringListCol:
		d.dataStringList[idx] = c.strs
	case StringLargeCol:
		d.dataStringLarge[idx] = c.large
	case IntCol:
		d.dataInt[idx] = c.i8
	case Int64Col:
		d.dataInt64[idx] = c.i
	case Int64ListCol:
		d.dataInt64List[idx] = c.ints
	case FloatCol:
		d.dataFloat[idx] = c.f
	case ServiceMemberListCol:
		d.dataServiceMemberList[idx] = c.members
	case InterfaceListCol:
		d.dataInterfaceList[idx] = c.anyList
	default:
		log.Panicf("unsupported column %s (type %d) in table %s", col.Name, col.DataType, d.dataStore.table.name.String())
	}
}

// valueDecoder reads json values directly into typed cells without creating intermediate generic values.
// Values which do not have the expected json type are handled by the generic conversion, so the result is
// always the same as converting the generic value.
type valueDecoder struct {
	intItem     rjson.ArrayValueHandlerFunc
	pairItem    rjson.ArrayValueHandlerFunc
	memItem     rjson.ArrayValueHandlerFunc
	strItem     rjson.ArrayValueHandlerFunc
	pair        [2]string
	pairBuf     rjson.Buffer
	listBuf     rjson.Buffer
	members     []ServiceMember
	interned    []map[string]string
	strBuf      []byte
	strs        []string
	ints        []int64
	reader      rjson.ValueReader
	numPair     int
	numInterned int
	slot        int
	mismatch    bool
}

// maxControlChar is the highest control character which is not allowed in json strings.
const maxControlChar = 0x1f

// maxInternedStrings limits the memory of the temporary string lookup tables.
const maxInternedStrings = 250000

// newValueDecoder creates a decoder, numSlots is the number of values of a row which can share equal strings.
func newValueDecoder(numSlots int) *valueDecoder {
	dec := &valueDecoder{interned: make([]map[string]string, numSlots)}
	dec.strItem = dec.handleStringItem
	dec.intItem = dec.handleIntItem
	dec.memItem = dec.handleMemberItem
	dec.pairItem = dec.handlePairItem

	return dec
}

// internString returns the shared string for the bytes. Looking up already known strings does not allocate
// and avoids the more expensive global unique lookup.
func (dec *valueDecoder) internString(slot int, b []byte) string {
	if slot < 0 || slot >= len(dec.interned) {
		return unique.Make(string(b)).Value()
	}
	table := dec.interned[slot]
	if str, ok := table[string(b)]; ok {
		return str
	}
	str := unique.Make(string(b)).Value()
	if dec.numInterned < maxInternedStrings {
		if table == nil {
			table = make(map[string]string)
			dec.interned[slot] = table
		}
		table[str] = str
		dec.numInterned++
	}

	return str
}

// decode reads the value at the front of data into the cell and returns the number of bytes used.
func (dec *valueDecoder) decode(data []byte, col *Column, slot int, c *cell) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	val := data[pos:]

	n, ok, err := dec.decodeTyped(val, tkn, col, slot, c)
	if err != nil {
		return pos + n, err
	}
	if ok {
		return pos + n, nil
	}

	generic, n, err := dec.reader.ReadValue(val)
	if err != nil {
		return pos + n, err
	}
	c.fromAny(col, generic)

	return pos + n, nil
}

// decodeTyped handles the expected json types of a column, it returns false if the value must be converted by the generic fallback.
func (dec *valueDecoder) decodeTyped(val []byte, tkn rjson.TokenType, col *Column, slot int, c *cell) (n int, ok bool, err error) {
	switch col.DataType {
	case StringCol:
		return dec.decodeString(val, tkn, slot, c)
	case StringLargeCol:
		return dec.decodeLargeString(val, tkn, c)
	case IntCol, Int64Col, FloatCol:
		return dec.decodeNumber(val, tkn, col.DataType, c)
	case StringListCol:
		return dec.decodeStringList(val, tkn, col, slot, c)
	case Int64ListCol:
		return dec.decodeInt64List(val, tkn, c)
	case ServiceMemberListCol:
		return dec.decodeMemberList(val, tkn, slot, c)
	default:
		// everything else uses the generic conversion
		return 0, false, nil
	}
}

func (dec *valueDecoder) decodeString(val []byte, tkn rjson.TokenType, slot int, c *cell) (n int, ok bool, err error) {
	if tkn == rjson.NullType {
		n, err = rjson.ReadNull(val)
		c.s = ""

		return n, err == nil, err
	}
	if tkn != rjson.StringType {
		return 0, false, nil
	}
	var b []byte
	b, n, err = dec.readString(val)
	if err != nil {
		return n, false, err
	}
	c.s = dec.internString(slot, b)

	return n, true, nil
}

func (dec *valueDecoder) decodeLargeString(val []byte, tkn rjson.TokenType, c *cell) (n int, ok bool, err error) {
	if tkn == rjson.NullType {
		n, err = rjson.ReadNull(val)
		empty := ""
		c.large.Set(&empty)

		return n, err == nil, err
	}
	if tkn != rjson.StringType {
		return 0, false, nil
	}
	var b []byte
	b, n, err = dec.readString(val)
	if err != nil {
		return n, false, err
	}
	str := string(b)
	c.large.Set(&str)

	return n, true, nil
}

func (dec *valueDecoder) decodeNumber(val []byte, tkn rjson.TokenType, dataType DataType, c *cell) (n int, ok bool, err error) {
	if tkn != rjson.NumberType {
		return 0, false, nil
	}
	var f float64
	f, n, err = rjson.ReadFloat64(val)
	if err != nil {
		return n, false, err
	}
	switch dataType {
	case IntCol:
		c.i8 = checkInt8Bounds(int64(f))
	case Int64Col:
		c.i = int64(f)
	default:
		c.f = f
	}

	return n, true, nil
}

func (dec *valueDecoder) decodeStringList(val []byte, tkn rjson.TokenType, col *Column, slot int, c *cell) (n int, ok bool, err error) {
	if tkn != rjson.ArrayStartType {
		return 0, false, nil
	}
	dec.strs = dec.strs[:0]
	dec.mismatch = false
	dec.slot = slot
	n, err = rjson.HandleArrayValues(val, dec.strItem, &dec.listBuf)
	if err != nil || dec.mismatch {
		return n, false, err
	}
	if len(dec.strs) == 0 {
		c.strs = []string{}
	} else {
		c.strs = dedupStringList(dec.strs, col.SortedList)
	}

	return n, true, nil
}

func (dec *valueDecoder) decodeInt64List(val []byte, tkn rjson.TokenType, c *cell) (n int, ok bool, err error) {
	if tkn != rjson.ArrayStartType {
		return 0, false, nil
	}
	dec.ints = dec.ints[:0]
	dec.mismatch = false
	n, err = rjson.HandleArrayValues(val, dec.intItem, &dec.listBuf)
	if err != nil || dec.mismatch {
		return n, false, err
	}
	c.ints = make([]int64, len(dec.ints))
	copy(c.ints, dec.ints)

	return n, true, nil
}

func (dec *valueDecoder) decodeMemberList(val []byte, tkn rjson.TokenType, slot int, c *cell) (n int, ok bool, err error) {
	if tkn != rjson.ArrayStartType {
		return 0, false, nil
	}
	dec.members = dec.members[:0]
	dec.mismatch = false
	dec.slot = slot
	n, err = rjson.HandleArrayValues(val, dec.memItem, &dec.listBuf)
	if err != nil || dec.mismatch {
		return n, false, err
	}
	c.members = make([]ServiceMember, len(dec.members))
	copy(c.members, dec.members)

	return n, true, nil
}

func (dec *valueDecoder) handleStringItem(data []byte) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	if tkn != rjson.StringType {
		dec.mismatch = true

		return skipValueAt(data, pos)
	}
	b, n, err := dec.readString(data[pos:])
	if err != nil {
		return pos + n, err
	}
	dec.strs = append(dec.strs, dec.internString(dec.slot, b))

	return pos + n, nil
}

func (dec *valueDecoder) handleIntItem(data []byte) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	if tkn != rjson.NumberType {
		dec.mismatch = true

		return skipValueAt(data, pos)
	}
	f, n, err := rjson.ReadFloat64(data[pos:])
	if err != nil {
		return pos + n, err
	}
	dec.ints = append(dec.ints, int64(f))

	return pos + n, nil
}

// handleMemberItem reads one [host, service] pair of a service member list.
func (dec *valueDecoder) handleMemberItem(data []byte) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	if tkn != rjson.ArrayStartType {
		dec.mismatch = true

		return skipValueAt(data, pos)
	}
	dec.numPair = 0
	n, err := rjson.HandleArrayValues(data[pos:], dec.pairItem, &dec.pairBuf)
	if err != nil {
		return pos + n, err
	}
	if dec.numPair != 2 {
		dec.mismatch = true

		return pos + n, nil
	}
	dec.members = append(dec.members, ServiceMember{dec.pair[0], dec.pair[1]})

	return pos + n, nil
}

// handlePairItem reads one string of a [host, service] pair.
func (dec *valueDecoder) handlePairItem(data []byte) (int, error) {
	tkn, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}
	pos--
	if tkn != rjson.StringType || dec.numPair >= len(dec.pair) {
		dec.mismatch = true
		dec.numPair++

		return skipValueAt(data, pos)
	}
	b, n, err := dec.readString(data[pos:])
	if err != nil {
		return pos + n, err
	}
	dec.pair[dec.numPair] = dec.internString(dec.slot, b)
	dec.numPair++

	return pos + n, nil
}

// readString returns the content of the json string at the front of val and the number of bytes used.
// The returned bytes are only valid until the next read.
// Strings without escape sequences are returned as is. For the others the string is cut out first because
// rjson sizes its buffer by all remaining data, which is the whole response for small results.
func (dec *valueDecoder) readString(val []byte) (str []byte, n int, err error) {
	if len(val) == 0 || val[0] != '"' {
		return rjson.ReadStringBytes(val, dec.strBuf[:0])
	}
	for i := 1; i < len(val); i++ {
		switch chr := val[i]; {
		case chr == '"':
			return val[1:i], i + 1, nil
		case chr == '\\':
			end := i
			for ; end < len(val) && val[end] != '"'; end++ {
				if val[end] == '\\' {
					end++
				}
			}
			str, n, err = rjson.ReadStringBytes(val[:min(end+1, len(val))], dec.strBuf[:0])
			dec.strBuf = str[:0]

			return str, n, err
		case chr <= maxControlChar:
			return rjson.ReadStringBytes(val, dec.strBuf[:0])
		}
	}

	return rjson.ReadStringBytes(val, dec.strBuf[:0])
}

// skip skips the value at the front of data and returns the number of bytes used.
func (dec *valueDecoder) skip(data []byte) (int, error) {
	_, pos, err := rjson.NextTokenType(data)
	if err != nil {
		return pos, err
	}

	return skipValueAt(data, pos-1)
}

// skipValueAt skips the value starting at pos in data and returns the position after it.
func skipValueAt(data []byte, pos int) (int, error) {
	n, err := rjson.SkipValue(data[pos:], nil)

	return pos + n, err
}

// initialRowParser parses rows of the initial sync directly into new data rows.
type initialRowParser struct {
	dec     *valueDecoder
	store   *DataStore
	row     *DataRow
	columns ColumnList
	handler rjson.ArrayValueHandlerFunc
	rowBuf  rjson.Buffer
	cell    cell
	now     float64
	idx     int
}

func newInitialRowParser(store *DataStore, columns ColumnList, now float64) *initialRowParser {
	p := &initialRowParser{
		dec:     newValueDecoder(len(columns)),
		store:   store,
		columns: columns,
		now:     now,
	}
	p.handler = p.handleValue

	return p
}

func (p *initialRowParser) ParseRow(data []byte) (row any, n int, err error) {
	if p.row == nil {
		p.row = newDataRowStorage(p.store, p.now)
	}
	p.idx = 0
	n, err = rjson.HandleArrayValues(data, p.handler, &p.rowBuf)
	if err != nil {
		return nil, n, err
	}

	dataRow := p.row
	p.row = nil
	dataRow.setLowerCaseCache()

	return dataRow, n, nil
}

// numValues returns the number of values found in the last parsed row.
func (p *initialRowParser) numValues() int {
	return p.idx
}

func (p *initialRowParser) handleValue(data []byte) (int, error) {
	idx := p.idx
	p.idx++
	if idx >= len(p.columns) {
		return p.dec.skip(data)
	}

	col := p.columns[idx]
	n, err := p.dec.decode(data, col, idx, &p.cell)
	if err != nil {
		return n, err
	}
	if col.StorageType == LocalStore {
		p.row.setCell(col, &p.cell)
	}

	return n, nil
}
