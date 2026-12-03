package lmd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

var streamTables = []TableName{TableStatus, TableHosts, TableServices, TableComments, TableDowntimes, TableHostgroups, TableServicegroups, TableTimeperiods, TableContacts}

type streamFrame struct {
	err  error
	name string
	rows ResultSet
}

// Only the peer update loop applies frames or changes subscriptions.
type peerStream struct {
	store        *DataStoreSet
	frames       chan streamFrame
	cancel       context.CancelFunc
	retry        time.Time
	addr         string
	snapshots    int
	snapshotRows int
}

func (s *peerStream) stop() {
	if s.cancel != nil {
		s.cancel()
		s.store.streaming.Store(false)
		s.frames = nil
		s.cancel = nil
	}
}

func (s *peerStream) start(ctx context.Context, peer *Peer) {
	store, addr := peer.data.Load(), peer.peerAddr.Get()
	if s.store != store || s.addr != addr || peer.peerState.Get() != PeerStatusUp {
		s.stop()
	}
	if s.cancel != nil || store == nil || peer.peerState.Get() != PeerStatusUp || time.Now().Before(s.retry) {
		return
	}
	if _, ok := store.sync.(*SyncStrategyLastUpdate); !ok {
		return
	}
	address, kind := extractConnType(addr)
	if kind == ConnTypeHTTP {
		return
	}
	var request strings.Builder
	request.WriteString("STREAM\n")
	for _, name := range streamTables {
		table := store.get(name)
		if table == nil {
			return
		}
		columns, _ := table.streamColumns()
		fmt.Fprintf(&request, "GET %s\nColumns: %s\n", name.String(), strings.Join(columns, " "))
	}
	request.WriteByte('\n')
	ctx, cancel := context.WithCancel(ctx)
	frames := make(chan streamFrame)
	s.store, s.addr, s.cancel, s.frames, s.snapshots = store, addr, cancel, frames, 0
	s.snapshotRows = 0
	go func() {
		conn, err := peer.openConnection(address, kind)
		if err == nil {
			closeOnCancel := context.AfterFunc(ctx, func() { conn.Close() })
			defer closeOnCancel()
			defer conn.Close()
			err = readPeerStream(ctx, conn, request.String(), frames, time.Duration(peer.lmd.Config.NetTimeout)*time.Second)
		}
		select {
		case frames <- streamFrame{err: err}:
		case <-ctx.Done():
		}
	}()
}

func readPeerStream(ctx context.Context, conn net.Conn, request string, frames chan<- streamFrame, timeout time.Duration) error {
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if _, err := io.WriteString(conn, request); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	for {
		if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			return err
		}
		header, err := reader.ReadSlice('\n')
		if err != nil {
			return err
		}
		name, length, _ := strings.Cut(strings.TrimSuffix(string(header), "\n"), " ")
		size, err := strconv.Atoi(length)
		if err != nil || size < 0 || int64(size) > MaxJSONResponseSize {
			return fmt.Errorf("invalid stream header: %.80q", header)
		}
		frame := streamFrame{name: name}
		if size != 0 {
			if err := readStreamFramePayload(reader, size, &frame); err != nil {
				return err
			}
		}
		if name == "ping" {
			continue
		}
		select {
		case frames <- frame:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func readStreamFramePayload(reader *bufio.Reader, size int, frame *streamFrame) error {
	payload, err := io.ReadAll(io.LimitReader(reader, int64(size)))
	if err != nil {
		return err
	}
	if len(payload) != size {
		return io.ErrUnexpectedEOF
	}
	if err := json.Unmarshal(payload, &frame.rows); err != nil || frame.rows == nil {
		return fmt.Errorf("invalid stream data for %s", frame.name)
	}

	return nil
}

func (s *peerStream) apply(ctx context.Context, frame streamFrame) error {
	peer := s.store.peer
	if s.store != peer.data.Load() || s.addr != peer.peerAddr.Get() || peer.peerState.Get() != PeerStatusUp {
		s.stop()

		return nil
	}
	err := frame.err
	if err == nil {
		err = s.applyFrame(ctx, frame)
	}
	if err != nil {
		logWith(peer).Warnf("stream stopped, using polling: %s", err)
		s.stop()
		s.retry = time.Now().Add(30 * time.Second)
		if s.snapshots > 0 || s.snapshotRows > 0 {
			// A disconnect can leave changes older than the newest cached timestamp.
			return &PeerError{kind: RestartRequiredError, msg: err.Error()}
		}
		peer.scheduleImmediateUpdate()
	}

	return err
}

func (s *peerStream) applyFrame(ctx context.Context, frame streamFrame) error {
	initial := !s.store.streaming.Load()
	if frame.name == "ready" && initial && s.snapshots == len(streamTables) {
		s.store.streaming.Store(true)
		logWith(s.store.peer).Infof("streaming peer updates")

		return nil
	}
	tableName, more := strings.CutSuffix(frame.name, "+")
	for i, name := range streamTables {
		if tableName != name.String() {
			continue
		}
		if initial && i != s.snapshots || more && (!initial || (name != TableHosts && name != TableServices)) {
			return fmt.Errorf("unexpected stream snapshot: %s", frame.name)
		}
		if initial {
			s.snapshotRows += len(frame.rows)
			if !more {
				if name != TableComments && name != TableDowntimes && s.snapshotRows != len(s.store.get(name).data) {
					return &PeerError{kind: RestartRequiredError, msg: "stream snapshot object count changed"}
				}
				s.snapshots++
				s.snapshotRows = 0
			}
		}

		return s.store.applyStreamRows(ctx, name, frame.rows)
	}

	return fmt.Errorf("unknown stream frame: %q", frame.name)
}

func (ds *DataStoreSet) applyStreamRows(ctx context.Context, name TableName, rows ResultSet) error {
	table := ds.get(name)
	keys, columns := table.streamColumns()
	for _, row := range rows {
		if len(row) != len(keys) {
			return fmt.Errorf("wrong column count in streamed %s", name.String())
		}
	}
	if name == TableComments || name == TableDowntimes {
		table = NewDataStore(table.table, ds.peer)
		table.dataSet = ds
		if err := table.insertData(ctx, rows, columns, true); err != nil {
			return err
		}
		ds.setTable(name, table)

		return ds.buildDowntimeCommentsList(name)
	}
	if name == TableStatus {
		if len(rows) != 1 {
			return fmt.Errorf("expected one status row")
		}
		if err := ds.peer.checkBackendRestarted(0, rows, columns); err != nil {
			return err
		}
	}
	table.lock.Lock()
	defer table.lock.Unlock()
	now := currentUnixTime()
	for _, values := range rows {
		var row *DataRow
		switch name {
		case TableStatus:
			row = table.data[0]
		case TableServices:
			row = table.index2[interface2stringNoDedup(values[0])][interface2stringNoDedup(values[1])]
		default:
			row = table.index[interface2stringNoDedup(values[0])]
		}
		if row == nil {
			return &PeerError{kind: RestartRequiredError, msg: "unknown object in stream"}
		}
		if err := row.UpdateValues(len(table.table.primaryKey), values, columns, now); err != nil {
			return err
		}
	}

	return nil
}

func (d *DataStore) streamColumns() ([]string, ColumnList) {
	if d.table.name == TableComments || d.table.name == TableDowntimes {
		return d.GetInitialColumns()
	}

	return d.dynamicColumnNamesCache, d.dynamicColumnCache
}
