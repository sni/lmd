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

func TestDSCommentsRebuildResetsRemoved(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 10, 10)
	PauseTestPeers(peer)

	data := peer.data.Load()
	require.NoError(t, data.buildDowntimeCommentsList(TableComments))

	hostStore := data.get(TableHosts)
	serviceStore := data.get(TableServices)
	hostIdx := hostStore.table.GetColumn("comments").Index
	serviceIdx := serviceStore.table.GetColumn("comments").Index
	countIDs := func() (n int) {
		for _, row := range hostStore.data {
			n += len(row.dataInt64List[hostIdx])
		}
		for _, row := range serviceStore.data {
			n += len(row.dataInt64List[serviceIdx])
		}

		return n
	}
	require.Positive(t, countIDs())

	comments := data.get(TableComments)
	comments.lock.Lock()
	comments.data = nil
	comments.lock.Unlock()

	require.NoError(t, data.buildDowntimeCommentsList(TableComments))
	require.Zero(t, countIDs())

	require.NoError(t, cleanup())
}
