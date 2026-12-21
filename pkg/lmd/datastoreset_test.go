package lmd

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComposeTimestamp1(t *testing.T) {
	timestamps := []int64{1, 3, 5}
	expect := []string{
		"Filter: last_update = 1\n",
		"Filter: last_update = 3\n",
		"Filter: last_update = 5\n",
		"Or: 3\n",
	}
	s := SyncStrategyLastCheck{}
	assert.Equal(t, expect, s.composeTimestampFilter(timestamps, "last_update"))
}

func TestComposeTimestamp2(t *testing.T) {
	ts := []int64{1, 2, 3}
	expect := []string{
		"Filter: last_check >= 1\nFilter: last_check <= 3\nAnd: 2\n",
	}
	s := SyncStrategyLastCheck{}
	assert.Equal(t, expect, s.composeTimestampFilter(ts, "last_check"))
}

func TestComposeTimestamp3(t *testing.T) {
	timestamps := []int64{1, 2, 3, 5, 7, 8, 9}
	expect := []string{
		"Filter: last_check >= 1\nFilter: last_check <= 3\nAnd: 2\n",
		"Filter: last_check = 5\n",
		"Filter: last_check >= 7\nFilter: last_check <= 9\nAnd: 2\n",
		"Or: 3\n",
	}
	s := SyncStrategyLastCheck{}
	assert.Equal(t, expect, s.composeTimestampFilter(timestamps, "last_check"))
}

func TestDSHasChanged(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 10, 10)
	PauseTestPeers(peer)

	data := peer.data.Load()
	s := SyncStrategyLastCheck{store: data}
	err := s.reloadIfNumberOfObjectsChanged(t.Context())
	require.NoError(t, err)

	err = cleanup()
	require.NoError(t, err)
}

func TestDSFullUpdate(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 10, 10)
	PauseTestPeers(peer)

	peer.scheduleImmediateUpdate()
	data := peer.data.Load()
	_, _, err := data.updateDeltaServices(t.Context(), fmt.Sprintf("Filter: host_name = %s\nFilter: description = %s\n", "test", "test"))
	require.NoError(t, err)

	err = cleanup()
	require.NoError(t, err)
}

func TestDSDowntimesComments(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 10, 10)
	PauseTestPeers(peer)

	data := peer.data.Load()
	err := data.buildDowntimeCommentsList(TableComments)
	require.NoError(t, err)

	err = data.buildDowntimeCommentsList(TableDowntimes)
	require.NoError(t, err)

	err = cleanup()
	require.NoError(t, err)
}

func TestUpdatePathsRejectShortRows(t *testing.T) {
	lmd := createTestLMDInstance()
	peer := NewPeer(lmd, &Connection{Source: []string{"127.0.0.1:1"}, Name: "TestPeer", ID: "testid"})

	assertShortRow := func(table TableName, offset int, row []any) {
		t.Helper()
		store := NewDataStore(Objects.Tables[table], peer)
		_, err := store.prepareDataUpdateSet(offset, ResultSet{row}, store.dynamicColumnCache)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "len mismatch")
	}
	assertShortRow(TableHosts, 1, []any{})
	assertShortRow(TableServices, 2, []any{1.0})

	dataSet := NewDataStoreSet(peer)
	timeperiods := NewDataStore(Objects.Tables[TableTimeperiods], peer)
	err := dataSet.updateTimeperiodsData(t.Context(), 1, timeperiods, ResultSet{{}}, timeperiods.dynamicColumnCache)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "len mismatch")

	hosts := NewDataStore(Objects.Tables[TableHosts], peer)
	columns := ColumnList{Objects.Tables[TableHosts].GetColumn("last_check")}
	strategy := SyncStrategyLastCheck{store: dataSet}
	_, err = strategy.getMissingTimestamps(t.Context(), hosts, ResultSet{{}}, columns, 1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "len mismatch")
}
