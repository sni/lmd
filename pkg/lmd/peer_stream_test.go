package lmd

import (
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPeerStreamFraming(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	frames := make(chan streamFrame, 2)
	done := make(chan error, 1)
	ctx := t.Context()
	go func() {
		done <- readPeerStream(ctx, client, "STREAM 1\n\n", frames, time.Second)
	}()
	req := make([]byte, len("STREAM 1\n\n"))
	_, err := io.ReadFull(server, req)
	require.NoError(t, err)
	require.Equal(t, "STREAM 1\n\n", string(req))
	payload := `[["host","line one\nline two"]]`
	_, err = fmt.Fprintf(server, "ready 0\nping 0\nhosts %d\n%s", len(payload), payload)
	require.NoError(t, err)
	require.Equal(t, "ready", (<-frames).name)
	require.Equal(t, streamFrame{name: "hosts", rows: ResultSet{{"host", "line one\nline two"}}}, <-frames)
	_, err = io.WriteString(server, "services 99\n[")
	require.NoError(t, err)
	require.NoError(t, server.Close())
	require.ErrorIs(t, <-done, io.ErrUnexpectedEOF)
}

func TestPeerStreamLoss(t *testing.T) {
	peer, cleanup, _ := StartTestPeer(t, 1, 1, 2)
	defer func() { require.NoError(t, cleanup()) }()
	PauseTestPeers(peer)
	store := peer.data.Load()
	stream := peerStream{store: store, addr: peer.peerAddr.Get(), cancel: func() {}}
	require.Error(t, stream.applyFrame(t.Context(), streamFrame{name: "ready"}))
	require.False(t, store.streaming.Load())
	var delta streamFrame
	for _, name := range streamTables {
		columns, _ := store.get(name).streamColumns()
		req := &Request{Table: name, Columns: columns}
		peer.setQueryOptions(req)
		rows, _, err := peer.Query(t.Context(), req)
		require.NoError(t, err)
		if name == TableServices {
			require.Len(t, rows, 2)
			require.NoError(t, stream.applyFrame(t.Context(), streamFrame{name: "services+", rows: rows[:1]}))
			rows = rows[1:]
			delta = streamFrame{name: "services", rows: rows}
		}
		require.NoError(t, stream.applyFrame(t.Context(), streamFrame{name: name.String(), rows: rows}))
	}
	require.NoError(t, stream.applyFrame(t.Context(), streamFrame{name: "ready"}))
	require.True(t, store.streaming.Load())
	before := peer.queries.Load()
	services := store.get(TableServices)
	delta.rows[0][slices.Index(services.dynamicColumnNamesCache, "plugin_output")] = "same state, new output"
	require.NoError(t, stream.applyFrame(t.Context(), delta))
	row := services.index2["testhost_1"]["testsvc_2"]
	require.Equal(t, "same state, new output", row.GetStringByName("plugin_output"))
	require.NoError(t, store.updateDelta(t.Context(), 0, currentUnixTime()))
	require.Equal(t, before, peer.queries.Load())
	err := stream.apply(t.Context(), streamFrame{err: io.ErrUnexpectedEOF})
	var peerErr *PeerError
	require.ErrorAs(t, err, &peerErr)
	require.Equal(t, RestartRequiredError, peerErr.kind)
	require.False(t, store.streaming.Load())
}
