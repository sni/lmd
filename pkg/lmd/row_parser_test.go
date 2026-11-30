package lmd

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/willabides/rjson"
)

// testRowTypes covers every data type with at least one column.
var testRowTypes = []DataType{StringCol, StringListCol, StringLargeCol, IntCol, Int64Col, Int64ListCol, FloatCol, ServiceMemberListCol, InterfaceListCol}

// newTestRowStore creates a synthetic table with all data types.
func newTestRowStore() *DataStore {
	tbl := &Table{
		name:         TableTimeperiods,
		lock:         NewRWMutex("rowtest"),
		dataSizes:    make(map[DataType]int),
		columnsIndex: make(map[string]*Column),
	}
	for i, dt := range testRowTypes {
		tbl.AddExtraColumn(fmt.Sprintf("col%d", i+1), LocalStore, Static, dt, NoFlags, "test column")
	}

	return NewDataStore(tbl, nil)
}

var oddLongString = func() string {
	long := make([]byte, 4096)
	for i := range long {
		long[i] = 'a' // compresses well, exceeds CompressionMinimumSize
	}

	return `"long` + string(long) + `"`
}()

// oddValue returns an odd (unexpected shape) value for the column type.
func oddValue(colType DataType) string {
	switch colType {
	case StringCol:
		return `"escaped \" \\ \n \u00e4 \ud83d\ude00"`
	case StringListCol:
		return `["dup", "dup", null, 3]`
	case StringLargeCol:
		return `1.5` // number instead of string
	case IntCol:
		return `300` // out of int8 range
	case Int64Col:
		return `1e30`
	case Int64ListCol:
		return `[9999999999999999999999, 3.5, null]`
	case FloatCol:
		return `1.5`
	case ServiceMemberListCol:
		return `[["one"], ["a", "b", "c"], ["x", 2], "str", [["deep"]], null, 3]`
	case InterfaceListCol:
		return `["str", 1.5, null, ["nested", {}]]`
	default:
		panic(fmt.Sprintf("unsupported type %s", colType))
	}
}

// newTestRows builds one row with an odd shape per column type and a whitespace-only row.
func newTestRows(columns ColumnList) map[string][]byte {
	// first index per column type, gets the odd value
	perType := map[DataType]int{}
	for i, col := range columns {
		if _, done := perType[col.DataType]; !done {
			perType[col.DataType] = i
		}
	}

	rows := map[string][]byte{}
	for idx := range columns {
		row := make([]byte, 0, 128*len(columns))
		row = append(row, '[')
		for j, col := range columns {
			if j > 0 {
				row = append(row, ',')
			}
			if perType[col.DataType] == j {
				row = append(row, oddValue(col.DataType)...)
			} else {
				row = append(row, "null"...)
			}
		}
		row = append(row, ']')

		rows[fmt.Sprintf("%s_col%d", columns[idx].DataType, idx+1)] = row
	}

	// long string in the string large column, gets zstd compressed
	longRow := make([]byte, 0, 4096+len(columns))
	longRow = append(longRow, '[')
	long := false
	for j := range columns {
		if j > 0 {
			longRow = append(longRow, ',')
		}
		if !long && columns[j].DataType == StringLargeCol {
			longRow = append(longRow, oddLongString...)
			long = true
		} else {
			longRow = append(longRow, "null"...)
		}
	}
	longRow = append(longRow, ']')
	rows["large_long"] = longRow

	// whitespace/newlines inside the row
	whitespaceRow := make([]byte, 0, 8*len(columns))
	whitespaceRow = append(whitespaceRow, '[')
	for i := range columns {
		if i > 0 {
			whitespaceRow = append(whitespaceRow, ",\n\t"...)
		}
		whitespaceRow = append(whitespaceRow, "null"...)
	}
	whitespaceRow = append(whitespaceRow, ']')
	rows["whitespace"] = whitespaceRow

	// empty lists are stored as empty, non-nil slices
	emptyRow := make([]byte, 0, 8*len(columns))
	emptyRow = append(emptyRow, '[')
	for j, col := range columns {
		if j > 0 {
			emptyRow = append(emptyRow, ',')
		}
		if col.DataType == StringListCol || col.DataType == Int64ListCol || col.DataType == ServiceMemberListCol {
			emptyRow = append(emptyRow, "[]"...)
		} else {
			emptyRow = append(emptyRow, "null"...)
		}
	}
	emptyRow = append(emptyRow, ']')
	rows["empty_lists"] = emptyRow

	return rows
}

// assertRowEqual compares all typed slices of two data rows.
func assertRowEqual(t *testing.T, oldRow, newRow *DataRow, columns ColumnList) {
	t.Helper()
	assert.Equal(t, oldRow.dataString, newRow.dataString)
	assert.Equal(t, oldRow.dataInt, newRow.dataInt)
	assert.Equal(t, oldRow.dataInt64, newRow.dataInt64)
	assert.Equal(t, oldRow.dataFloat, newRow.dataFloat)
	assert.InDelta(t, oldRow.lastUpdate, newRow.lastUpdate, 1e-9)
	for _, col := range columns {
		switch col.DataType {
		case StringListCol:
			assert.Equal(t, oldRow.dataStringList[col.Index], newRow.dataStringList[col.Index], col.Name)
			assert.Equal(t, oldRow.dataStringList[col.Index] == nil, newRow.dataStringList[col.Index] == nil, col.Name, "nil-ness")
		case Int64ListCol:
			assert.Equal(t, oldRow.dataInt64List[col.Index], newRow.dataInt64List[col.Index], col.Name)
			assert.Equal(t, oldRow.dataInt64List[col.Index] == nil, newRow.dataInt64List[col.Index] == nil, col.Name, "nil-ness")
		case ServiceMemberListCol:
			assert.Equal(t, oldRow.dataServiceMemberList[col.Index], newRow.dataServiceMemberList[col.Index], col.Name)
			assert.Equal(t, oldRow.dataServiceMemberList[col.Index] == nil, newRow.dataServiceMemberList[col.Index] == nil, col.Name, "nil-ness")
		case InterfaceListCol:
			assert.Equal(t, oldRow.dataInterfaceList[col.Index], newRow.dataInterfaceList[col.Index], col.Name)
			assert.Equal(t, oldRow.dataInterfaceList[col.Index] == nil, newRow.dataInterfaceList[col.Index] == nil, col.Name, "nil-ness")
		case StringLargeCol:
			assert.Equal(t, oldRow.dataStringLarge[col.Index].String(), newRow.dataStringLarge[col.Index].String(), col.Name)
		default:
			// no per-column comparison for scalar types
		}
	}
}

// compareRows parses data with the old (ReadArray + NewDataRow) and the new typed path and requires them to match.
func compareRows(t *testing.T, store *DataStore, columns ColumnList, data []byte, now float64, wantNum int) {
	t.Helper()
	oldReader := &rjson.ValueReader{}
	rowAny, nAny, errAny := oldReader.ReadArray(data)
	require.NoError(t, errAny, "old path: %q", data)
	oldRow, err := NewDataRow(store, rowAny, columns, now, false)
	require.NoError(t, err, "old path: %q", data)

	parser := newInitialRowParser(store, columns, now)
	rowNew, nNew, errNew := parser.ParseRow(data)
	require.NoError(t, errNew, "new path: %q", data)
	newRow := rowNew.(*DataRow)

	require.Equal(t, nAny, nNew, "byte count")
	if wantNum >= 0 {
		require.Equal(t, wantNum, parser.numValues())
	} else {
		require.Equal(t, len(rowAny), parser.numValues())
	}

	assertRowEqual(t, oldRow, newRow, columns)
}

func TestInitialRowParserMatchesGenericPath(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 2, 2)
	PauseTestPeers(peer)
	defer func() {
		require.NoError(t, cleanup())
	}()
	now := 1234.5

	testStore := newTestRowStore()
	_, testColumns := testStore.GetInitialColumns()
	require.Len(t, testColumns, 9, "column count")

	realStores := []struct {
		store *DataStore
		name  string
	}{
		{store: peer.data.Load().get(TableServices), name: "services"},
		{store: peer.data.Load().get(TableHosts), name: "hosts"},
		{store: peer.data.Load().get(TableServicegroups), name: "servicegroups"},
	}

	run := func(t *testing.T, store *DataStore, columns ColumnList) {
		t.Helper()
		for name, data := range newTestRows(columns) {
			t.Run(name, func(t *testing.T) {
				compareRows(t, store, columns, data, now, -1)
			})
		}
		// rows with wrong value count: the old path errors in NewDataRow, the new path succeeds
		// and numValues returns the number of values found
		for _, caseDef := range []struct {
			name    string
			data    []byte
			wantNum int
		}{
			{"too_many", append(append([]byte{'['}, bytes.Repeat([]byte(`"x",`), len(columns))...), '9', ']'), len(columns) + 1},
			{"too_few", []byte(`["a"]`), 1},
		} {
			t.Run(caseDef.name, func(t *testing.T) {
				rowAny, _, errAny := rjson.ReadArray(caseDef.data)
				require.NoError(t, errAny)
				_, err := NewDataRow(store, rowAny, columns, now, false)
				require.Error(t, err, "old path must reject rows with %d values", caseDef.wantNum)

				parser := newInitialRowParser(store, columns, now)
				_, _, errNew := parser.ParseRow(caseDef.data)
				require.NoError(t, errNew, "new path: %q", caseDef.data)
				assert.Equal(t, caseDef.wantNum, parser.numValues())
			})
		}
	}

	run(t, testStore, testColumns)
	for _, st := range realStores {
		_, columns := st.store.GetInitialColumns()
		require.NotEmpty(t, columns, st.name)
		t.Run(st.name, func(t *testing.T) {
			run(t, st.store, columns)
		})
	}
}

func TestInitialRowParserStreaming(t *testing.T) {
	store := newTestRowStore()
	_, columns := store.GetInitialColumns()
	// column indexes: 0=StringCol 1=StringListCol 2=StringLargeCol 3=IntCol 4=Int64Col 5=Int64ListCol 6=FloatCol 7=ServiceMemberListCol 8=InterfaceListCol
	row0 := buildRow(columns, map[int]string{0: `"a"`, 4: `42`})
	row1 := buildRow(columns, map[int]string{0: `"b"`, 4: `-7`})
	nanRow := buildRow(columns, map[int]string{4: `nan`})
	// real control byte (0x1b ESC) in a string, triggers "invalid json string", replaced by replaceInvalidUTF8
	badUTF8Row := buildRow(columns, map[int]string{0: string(append(append([]byte{'"', 'a'}, 0x1b), 'y', '"'))})

	docs := [][]byte{
		docWith(row0, row1),   // normal multi-row document
		docWith(nanRow, row1), // nan as number, tryRecoverJSON replaces it by 0
		docWith(badUTF8Row),   // invalid utf8 byte in a string
	}

	// use a small buffer so rows are split across reads
	oldBuf := jsonReadBufferSize.Load()
	jsonReadBufferSize.Store(32)
	defer jsonReadBufferSize.Store(oldBuf)

	for _, doc := range docs {
		readers := []func() io.Reader{
			func() io.Reader { return bytes.NewReader(doc) },
			func() io.Reader { return iotest.OneByteReader(bytes.NewReader(doc)) },
			func() io.Reader { return iotest.HalfReader(bytes.NewReader(doc)) },
		}
		for _, newReader := range readers {
			t.Run(fmt.Sprintf("%T", newReader()), func(t *testing.T) {
				oldRows, oldTotal, err := streamRows(t, store, columns, newReader(), nil)
				require.NoError(t, err)
				newRows, newTotal, err := streamRows(t, store, columns, newReader(), newInitialRowParser(store, columns, 42))
				require.NoError(t, err)
				require.Equal(t, oldTotal, newTotal, "total bytes")
				require.Len(t, newRows, len(oldRows), "row count")
				for i := range oldRows {
					assertRowEqual(t, oldRows[i], newRows[i], columns)
				}
			})
		}
	}
}

// buildRow builds a row of len(columns) values, all null except the raw values at the given indexes.
func buildRow(columns ColumnList, repl map[int]string) []byte {
	row := make([]byte, 0, 16*len(columns))
	row = append(row, '[')
	for j := range columns {
		if j > 0 {
			row = append(row, ',')
		}
		if v, ok := repl[j]; ok {
			row = append(row, v...)
		} else {
			row = append(row, "null"...)
		}
	}

	return append(row, ']')
}

// docWith wraps the rows in an outer array.
func docWith(rows ...[]byte) []byte {
	doc := []byte("[\n")
	for i, r := range rows {
		if i > 0 {
			doc = append(doc, ",\n"...)
		}
		doc = append(doc, r...)
	}

	return append(doc, "\n]"...)
}

// streamRows runs parseResponseMaxSizeCB once, returning the parsed *DataRow rows and total bytes.
func streamRows(t *testing.T, store *DataStore, columns ColumnList, r io.Reader, parser RowParser) ([]*DataRow, int, error) {
	t.Helper()
	var rows []*DataRow
	var total int
	_, total, err := parseResponseMaxSizeCB(r, func(row any, numBytes int) error {
		total += numBytes
		switch v := row.(type) {
		case *DataRow:
			rows = append(rows, v)
		case []any:
			dRow, dErr := NewDataRow(store, v, columns, 42, false)
			if dErr != nil {
				return dErr
			}
			rows = append(rows, dRow)
		}

		return nil
	}, parser, -1)
	if err != nil {
		return nil, 0, err
	}

	return rows, total, nil
}
