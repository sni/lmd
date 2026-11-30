package lmd

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deltaRowSnapshot is a deep copy of the typed values of a data row.
type deltaRowSnapshot struct {
	strs        []string
	strLists    [][]string
	large       []StringContainer
	i8          []int8
	i64         []int64
	i64Lists    [][]int64
	flt         []float64
	members     [][]ServiceMember
	ifaceLists  [][]any
	lastUpdated float64
}

func deltaSnapshot(row *DataRow) deltaRowSnapshot {
	return deltaRowSnapshot{
		strs:        slices.Clone(row.dataString),
		strLists:    deltaCloneNested(row.dataStringList),
		large:       slices.Clone(row.dataStringLarge),
		i8:          slices.Clone(row.dataInt),
		i64:         slices.Clone(row.dataInt64),
		i64Lists:    deltaCloneNested(row.dataInt64List),
		flt:         slices.Clone(row.dataFloat),
		members:     deltaCloneNested(row.dataServiceMemberList),
		ifaceLists:  deltaCloneNested(row.dataInterfaceList),
		lastUpdated: row.lastUpdate,
	}
}

func deltaCloneNested[T any](lists [][]T) [][]T {
	out := make([][]T, len(lists))
	for i, list := range lists {
		out[i] = slices.Clone(list)
	}

	return out
}

func deltaRestore(row *DataRow, snap *deltaRowSnapshot) {
	row.dataString = slices.Clone(snap.strs)
	row.dataStringList = deltaCloneNested(snap.strLists)
	row.dataStringLarge = slices.Clone(snap.large)
	row.dataInt = slices.Clone(snap.i8)
	row.dataInt64 = slices.Clone(snap.i64)
	row.dataInt64List = deltaCloneNested(snap.i64Lists)
	row.dataFloat = slices.Clone(snap.flt)
	row.dataServiceMemberList = deltaCloneNested(snap.members)
	row.dataInterfaceList = deltaCloneNested(snap.ifaceLists)
	row.lastUpdate = snap.lastUpdated
}

// deltaContent returns the comparable content of all rows, large strings are decompressed.
func deltaContent(store *DataStore, snaps []deltaRowSnapshot) []any {
	out := make([]any, 0, len(store.data))
	for rowIdx, row := range store.data {
		large := make([]string, len(row.dataStringLarge))
		for j := range row.dataStringLarge {
			large[j] = row.dataStringLarge[j].String()
		}
		out = append(out, []any{
			row.dataString, row.dataStringList, large, row.dataInt, row.dataInt64, row.dataInt64List,
			row.dataFloat, row.dataServiceMemberList, row.dataInterfaceList, row.lastUpdate != snaps[rowIdx].lastUpdated,
		})
	}

	return out
}

func deltaSnapshotAll(store *DataStore) []deltaRowSnapshot {
	snaps := make([]deltaRowSnapshot, len(store.data))
	for i, row := range store.data {
		snaps[i] = deltaSnapshot(row)
	}

	return snaps
}

func deltaRestoreAll(store *DataStore, snaps []deltaRowSnapshot) {
	for i, row := range store.data {
		deltaRestore(row, &snaps[i])
	}
}

// deltaVariants are the json values per data type, the first one is the expected shape.
var deltaVariants = map[DataType][]string{
	IntCol:         {`3`, `null`, `"7"`, `true`, `300`, `-1.9`, `1e2`, `[]`},
	Int64Col:       {`1700000123`, `null`, `"42"`, `false`, `-5`, `1.5e9`, `{"a":1}`},
	FloatCol:       {`2.25`, `null`, `"3.5"`, `true`, `-0.5`, `1e-3`, `[1]`},
	StringCol:      {`"abc"`, `null`, `5`, `true`, `"esc\"\\\n\t\u00e4\ud83d\ude00"`, `["x"]`, `""`},
	StringListCol:  {`["b","a","b"]`, `null`, `0`, `"single"`, `[]`, `["a",1,null]`, `[["x"]]`, `["\u00e4","c\"d"]`},
	StringLargeCol: {`"` + strings.Repeat("large output ", 60) + `"`, `null`, `5`, `"short"`, `"esc\n` + strings.Repeat("x", 600) + `"`},
}

// deltaDoc builds the json document of the given rows.
type deltaDoc struct {
	store   *DataStore
	offset  int
	lastIdx int // position of last_check in the dynamic columns
	updIdx  int // position of last_update in the dynamic columns
}

func newDeltaDoc(store *DataStore, offset int) *deltaDoc {
	doc := &deltaDoc{store: store, offset: offset, lastIdx: -1, updIdx: -1}
	for colIdx, col := range store.dynamicColumnCache {
		switch col.Name {
		case "last_check":
			doc.lastIdx = colIdx
		case "last_update":
			doc.updIdx = colIdx
		}
	}

	return doc
}

type deltaRowSpec struct {
	row         *DataRow
	checkDelta  int64 // added to the current last_check
	updateDelta float64
	variant     int // json value variant, rotated per column
}

// build returns the json for one row.
func (d *deltaDoc) build(spec deltaRowSpec) string {
	var vals []string
	for _, key := range d.store.table.primaryKey {
		vals = append(vals, fmt.Sprintf("%q", spec.row.GetStringByName(key)))
	}
	for colIdx, col := range d.store.dynamicColumnCache {
		switch colIdx {
		case d.lastIdx:
			vals = append(vals, fmt.Sprintf("%d", spec.row.dataInt64[col.Index]+spec.checkDelta))
		case d.updIdx:
			vals = append(vals, fmt.Sprintf("%f", spec.row.dataFloat[col.Index]+spec.updateDelta))
		default:
			variants := deltaVariants[col.DataType]
			vals = append(vals, variants[(spec.variant+colIdx)%len(variants)])
		}
	}

	return "[" + strings.Join(vals, ",") + "]"
}

func deltaJoin(rows ...string) []byte {
	return []byte("[\n" + strings.Join(rows, ",\n") + "\n]")
}

// deltaGeneric applies the document with the generic path.
func deltaGeneric(t *testing.T, storeSet *DataStoreSet, store *DataStore, offset int, doc []byte) (maxLastUpdate float64, err error) {
	t.Helper()
	res, _, err := parseJSONResult(doc)
	require.NoError(t, err)
	meta := &ResultMetaData{Request: &Request{Table: store.table.name}}
	updateSet, err := storeSet.insertDeltaDataResult(offset, res, meta, store)
	if err != nil {
		return 0, err
	}

	return store.maxLastUpdate(offset, updateSet), nil
}

// deltaTyped applies the document with the typed parser like updateDeltaTableTyped does.
func deltaTyped(t *testing.T, store *DataStore, offset int, doc []byte) (maxLastUpdate float64, err error) {
	t.Helper()
	plan := newDeltaPlan(store, offset)
	require.NotNil(t, plan)
	parser := newDeltaRowParser(store, plan)
	defer parser.release()

	clb := func(row any, _ int) error {
		res, ok := row.(*deltaRow)
		require.True(t, ok)
		switch res.kind {
		case deltaRowUnknown, deltaRowBadLength:
			return parser.err(res)
		case deltaRowUpdate:
			parser.batch.commit(res.row, res.full)
			maxLastUpdate = max(maxLastUpdate, res.lastUpdate)
		case deltaRowSkip:
		}

		return nil
	}
	_, _, err = parseResponseMaxSizeCB(bytes.NewReader(doc), clb, parser, -1)
	if err != nil {
		return 0, err
	}
	store.lock.Lock()
	parser.batch.apply(currentUnixTime())
	store.lock.Unlock()
	parser.batch.clear()

	return maxLastUpdate, nil
}

func TestDeltaParserMatchesGenericPath(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 3, 4)
	PauseTestPeers(peer)
	defer func() { require.NoError(t, cleanup()) }()
	storeSet := peer.data.Load()

	for _, name := range []TableName{TableHosts, TableServices} {
		store := storeSet.get(name)
		offset := len(store.table.primaryKey)
		require.GreaterOrEqual(t, len(store.data), 3, name.String())
		doc := newDeltaDoc(store, offset)
		require.GreaterOrEqual(t, doc.lastIdx, 0)
		require.GreaterOrEqual(t, doc.updIdx, 0)

		rows := store.data
		// rows are given in a different order and the first one is sent twice
		reordered := []*DataRow{rows[2], rows[0], rows[1], rows[0]}
		allVariants := func(checkDelta int64, updateDelta float64) []string {
			out := make([]string, 0, len(reordered))
			for i, row := range reordered {
				out = append(out, doc.build(deltaRowSpec{row: row, checkDelta: checkDelta, updateDelta: updateDelta, variant: i}))
			}

			return out
		}

		scenarios := map[string][]byte{
			"changed last_check and last_update": deltaJoin(allVariants(10, 1.5)...),
			"changed last_check only":            deltaJoin(allVariants(10, 0)...),
			"changed last_update only":           deltaJoin(allVariants(0, 1.5)...),
			"unchanged rows are skipped":         deltaJoin(allVariants(0, 0)...),
			"odd shapes":                         deltaJoin(oddRows(doc, rows)...),
			"unknown row":                        deltaJoin(strings.Replace(doc.build(deltaRowSpec{row: rows[0], checkDelta: 1}), `"`+rows[0].GetStringByName(store.table.primaryKey[0])+`"`, `"unknown"`, 1)),
			"too many values":                    deltaJoin(strings.TrimSuffix(doc.build(deltaRowSpec{row: rows[0], checkDelta: 1}), "]") + `,"extra"]`),
		}

		for scenario, jsonDoc := range scenarios {
			t.Run(name.String()+"/"+scenario, func(t *testing.T) {
				snaps := deltaSnapshotAll(store)
				maxA, errA := deltaGeneric(t, storeSet, store, offset, jsonDoc)
				contentA := deltaContent(store, snaps)
				deltaRestoreAll(store, snaps)

				maxB, errB := deltaTyped(t, store, offset, jsonDoc)
				contentB := deltaContent(store, snaps)
				deltaRestoreAll(store, snaps)

				if errA != nil || errB != nil {
					require.Error(t, errA)
					require.Error(t, errB)
					assert.Equal(t, errA.Error(), errB.Error())

					return
				}
				assert.Equal(t, contentA, contentB)
				assert.InDelta(t, maxA, maxB, 1e-9)
			})
		}
	}
}

// oddRows returns changed rows where every column has a different json shape.
func oddRows(doc *deltaDoc, rows []*DataRow) []string {
	out := make([]string, 0, len(rows)*8)
	for variant := range 8 {
		for _, row := range rows[:3] {
			out = append(out, doc.build(deltaRowSpec{row: row, checkDelta: int64(variant + 1), updateDelta: float64(variant), variant: variant}))
		}
	}

	return out
}

// numeric only updates are used for cores which do not have a last_update column.
func TestDeltaParserNumberOnlyUpdate(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 3, 4)
	PauseTestPeers(peer)
	defer func() { require.NoError(t, cleanup()) }()
	storeSet := peer.data.Load()

	flags := atomic.LoadUint32(&peer.flags)
	atomic.StoreUint32(&peer.flags, flags&^uint32(HasLastUpdateColumn))
	defer atomic.StoreUint32(&peer.flags, flags)

	for _, name := range []TableName{TableHosts, TableServices} {
		store := storeSet.get(name)
		offset := len(store.table.primaryKey)
		doc := newDeltaDoc(store, offset)

		for scenario, checkDelta := range map[string]int64{"unchanged last_check": 0, "changed last_check": 5} {
			t.Run(name.String()+"/"+scenario, func(t *testing.T) {
				jsonDoc := deltaJoin(
					doc.build(deltaRowSpec{row: store.data[0], checkDelta: checkDelta, updateDelta: 2, variant: 1}),
					doc.build(deltaRowSpec{row: store.data[1], checkDelta: checkDelta, updateDelta: 2, variant: 0}),
				)
				snaps := deltaSnapshotAll(store)
				_, errA := deltaGeneric(t, storeSet, store, offset, jsonDoc)
				require.NoError(t, errA)
				contentA := deltaContent(store, snaps)
				deltaRestoreAll(store, snaps)

				_, errB := deltaTyped(t, store, offset, jsonDoc)
				require.NoError(t, errB)
				assert.Equal(t, contentA, deltaContent(store, snaps))
				deltaRestoreAll(store, snaps)
			})
		}
	}
}

// updates with more rows than the chunk size are written in several steps.
func TestDeltaParserChunks(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 50, deltaChunkRows+500)
	PauseTestPeers(peer)
	defer func() { require.NoError(t, cleanup()) }()
	storeSet := peer.data.Load()
	store := storeSet.get(TableServices)
	require.Greater(t, len(store.data), deltaChunkRows)

	lastCheckIdx := store.GetColumn("last_check").Index
	for _, row := range store.data {
		row.dataInt64[lastCheckIdx] = -1
	}

	_, err := storeSet.updateDeltaServices(t.Context(), "Filter: host_name !=\n")
	require.NoError(t, err)

	for _, row := range store.data {
		require.NotEqual(t, int64(-1), row.dataInt64[lastCheckIdx], row.GetStringByName("host_name"))
	}
}
