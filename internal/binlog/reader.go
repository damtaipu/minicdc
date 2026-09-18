package binlog

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/dt2/mini-cdc/internal/checkpoint"
	"github.com/dt2/mini-cdc/internal/config"
	"github.com/dt2/mini-cdc/internal/health"
	"github.com/dt2/mini-cdc/internal/rabbit"
	"github.com/dt2/mini-cdc/internal/watcher"
	"github.com/go-mysql-org/go-mysql/client"
	gm "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

type Reader struct {
	cfg         *config.Config
	reg         *watcher.Registry
	pub         *rabbit.Publisher
	cp          *checkpoint.Store
	positions   binlogPositionSource
	health      *health.State
	logger      *slog.Logger
	currentFile string
}

type binlogPositionSource interface {
	Current() (checkpoint.Position, error)
	Contains(file string) (bool, error)
}

type mysqlBinlogPositionSource struct {
	cfg *config.Config
}

func New(cfg *config.Config, reg *watcher.Registry, pub *rabbit.Publisher, cp *checkpoint.Store, hs *health.State, logger *slog.Logger) *Reader {
	return &Reader{
		cfg:       cfg,
		reg:       reg,
		pub:       pub,
		cp:        cp,
		positions: &mysqlBinlogPositionSource{cfg: cfg},
		health:    hs,
		logger:    logger,
	}
}

func (r *Reader) Run(ctx context.Context) error {
	pos, err := r.startPosition()
	if err != nil {
		return err
	}
	r.currentFile = pos.File
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{ServerID: r.cfg.MySQL.ServerID, Flavor: r.cfg.MySQL.Flavor, Host: r.cfg.MySQL.Host, Port: r.cfg.MySQL.Port, User: r.cfg.MySQL.User, Password: r.cfg.MySQL.Password, HeartbeatPeriod: r.cfg.MySQL.HeartbeatInterval, MaxReconnectAttempts: 0})
	defer syncer.Close()
	streamer, err := syncer.StartSync(gm.Position{Name: pos.File, Pos: pos.Pos})
	if err != nil {
		return err
	}
	r.health.Update(func(h *health.State) {
		h.MySQLConnected = true
		h.BinlogStreaming = true
		h.LastHeartbeatAt = time.Now()
		h.Checkpoint = fmt.Sprintf("%s:%d", pos.File, pos.Pos)
	})
	for {
		ev, err := streamer.GetEvent(ctx)
		if err != nil {
			r.health.Update(func(h *health.State) { h.MySQLConnected = false; h.BinlogStreaming = false; h.LastError = err.Error() })
			return err
		}
		now := time.Now()
		r.health.Update(func(h *health.State) { h.LastHeartbeatAt = now; h.MySQLConnected = true; h.BinlogStreaming = true })
		if rot, ok := ev.Event.(*replication.RotateEvent); ok {
			r.currentFile = string(rot.NextLogName)
			p := checkpoint.Position{File: r.currentFile, Pos: uint32(rot.Position)}
			if err := r.cp.Save(p); err != nil {
				return err
			}
			r.health.Update(func(h *health.State) { h.Checkpoint = fmt.Sprintf("%s:%d", p.File, p.Pos) })
			continue
		}
		rowIndex := 0
		if err := r.handleEvent(ctx, ev, ev.Header.LogPos, &rowIndex); err != nil {
			return err
		}
		if ev.Header.LogPos > 0 && r.currentFile != "" {
			p := checkpoint.Position{File: r.currentFile, Pos: ev.Header.LogPos}
			if err := r.cp.Save(p); err != nil {
				return err
			}
			r.health.Update(func(h *health.State) { h.Checkpoint = fmt.Sprintf("%s:%d", p.File, p.Pos) })
		}
	}
}

func (r *Reader) startPosition() (checkpoint.Position, error) {
	pos, ok, err := r.cp.Load()
	if err != nil {
		return checkpoint.Position{}, fmt.Errorf("load checkpoint: %w", err)
	}
	if !ok {
		pos, err = r.positions.Current()
		if err != nil {
			return checkpoint.Position{}, fmt.Errorf("resolve initial binlog position: %w", err)
		}
		if err := r.cp.Save(pos); err != nil {
			return checkpoint.Position{}, fmt.Errorf("save initial checkpoint: %w", err)
		}
		r.logger.Info("no checkpoint found; starting from current MySQL binlog position", "file", pos.File, "pos", pos.Pos)
		return pos, nil
	}

	available, err := r.positions.Contains(pos.File)
	if err != nil {
		return checkpoint.Position{}, fmt.Errorf("validate checkpoint binlog %s: %w", pos.File, err)
	}
	if available {
		return pos, nil
	}

	if r.cfg.Checkpoint.OnMissingBinlog != config.OnMissingBinlogCurrent {
		r.logger.Error(
			"CDC STARTUP BLOCKED: checkpoint binlog is no longer available in MySQL",
			"alert", "CHECKPOINT_BINLOG_MISSING",
			"checkpointFile", pos.File,
			"checkpointPos", pos.Pos,
			"policy", config.OnMissingBinlogFail,
			"recovery", "restore the missing binlog or explicitly set checkpoint.onMissingBinlog=current to accept event loss",
		)
		return checkpoint.Position{}, fmt.Errorf(
			"CDC STARTUP BLOCKED: checkpoint binlog %s is no longer available in MySQL; recovery policy is %q",
			pos.File,
			config.OnMissingBinlogFail,
		)
	}

	current, err := r.positions.Current()
	if err != nil {
		return checkpoint.Position{}, fmt.Errorf("resolve current binlog position after missing checkpoint: %w", err)
	}
	if err := r.cp.Save(current); err != nil {
		return checkpoint.Position{}, fmt.Errorf("save recovered checkpoint: %w", err)
	}
	r.logger.Warn(
		"checkpoint binlog is no longer available; advanced to current MySQL position; events in the missing interval will not be published",
		"oldFile", pos.File,
		"oldPos", pos.Pos,
		"newFile", current.File,
		"newPos", current.Pos,
	)
	return current, nil
}

func (r *Reader) handleEvent(ctx context.Context, ev *replication.BinlogEvent, sourcePos uint32, rowIndex *int) error {
	switch event := ev.Event.(type) {
	case *replication.RowsEvent:
		return r.handleRows(ctx, ev, event, sourcePos, rowIndex)
	case *replication.TransactionPayloadEvent:
		r.logger.Info("compressed transaction received",
			"binlogFile", r.currentFile,
			"binlogPosition", sourcePos,
			"innerEvents", len(event.Events),
		)
		for _, inner := range event.Events {
			if err := r.handleEvent(ctx, inner, sourcePos, rowIndex); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Reader) handleRows(ctx context.Context, ev *replication.BinlogEvent, rows *replication.RowsEvent, sourcePos uint32, rowIndex *int) error {
	db, table := string(rows.Table.Schema), string(rows.Table.Table)
	names := rows.Table.ColumnNameString()
	if len(names) == 0 {
		return fmt.Errorf("column metadata missing for %s.%s; configure MySQL with binlog_row_metadata=FULL", db, table)
	}
	op := operation(ev.Header.EventType)
	type rowPair struct{ before, after map[string]any }
	var pairs []rowPair
	switch op {
	case "insert":
		for _, raw := range rows.Rows {
			pairs = append(pairs, rowPair{after: toMap(names, raw)})
		}
	case "delete":
		for _, raw := range rows.Rows {
			pairs = append(pairs, rowPair{before: toMap(names, raw), after: toMap(names, raw)})
		}
	case "update":
		for i := 0; i+1 < len(rows.Rows); i += 2 {
			pairs = append(pairs, rowPair{before: toMap(names, rows.Rows[i]), after: toMap(names, rows.Rows[i+1])})
		}
	default:
		return nil
	}
	for idx, pair := range pairs {
		idx += *rowIndex
		row := pair.after
		r.health.Update(func(h *health.State) { h.EventsReceived++; h.LastEventAt = time.Now() })
		matches := r.reg.Match(db, table, op, pair.before, row)
		if len(matches) == 0 {
			continue
		}
		for _, w := range matches {
			r.health.Update(func(h *health.State) { h.EventsMatched++ })
			id := fmt.Sprintf("%s:%s:%d:%d", w.Name, r.currentFile, sourcePos, idx)
			r.logger.Info("valid table change detected",
				"eventId", id,
				"watcher", w.Name,
				"database", db,
				"table", table,
				"operation", op,
				"routingKey", w.RoutingKey,
				"binlogFile", r.currentFile,
				"binlogPosition", sourcePos,
				"rowIndex", idx,
			)
			envelope := map[string]any{"eventId": id, "eventType": w.EventType, "occurredAt": time.Now().UTC().Format(time.RFC3339Nano), "source": map[string]any{"database": db, "table": table, "operation": op, "binlogFile": r.currentFile, "binlogPosition": sourcePos}, "data": row}
			body, _ := json.Marshal(envelope)
			pubCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := r.pub.Publish(pubCtx, w.RoutingKey, body)
			cancel()
			if err != nil {
				r.health.Update(func(h *health.State) { h.EventsFailed++; h.RabbitConnected = false; h.LastError = err.Error() })
				return fmt.Errorf("publish event %s: %w", id, err)
			}
			r.health.Update(func(h *health.State) {
				h.EventsPublished++
				h.RabbitConnected = true
				h.LastPublishedAt = time.Now()
				h.LastError = ""
			})
			r.logger.Info("event published to rabbitmq",
				"eventId", id,
				"exchange", r.cfg.RabbitMQ.Exchange,
				"routingKey", w.RoutingKey,
			)
		}
	}
	*rowIndex += len(pairs)
	return nil
}

func operation(t replication.EventType) string {
	switch t {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		return "insert"
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.PARTIAL_UPDATE_ROWS_EVENT:
		return "update"
	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		return "delete"
	default:
		return ""
	}
}
func toMap(names []string, row []any) map[string]any {
	m := make(map[string]any, len(names))
	for i, n := range names {
		if i < len(row) {
			m[n] = normalize(row[i])
		}
	}
	return m
}
func normalize(v any) any {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return v
}

func (s *mysqlBinlogPositionSource) connect() (*client.Conn, error) {
	addr := s.cfg.MySQL.Host + ":" + strconv.Itoa(int(s.cfg.MySQL.Port))
	return client.Connect(addr, s.cfg.MySQL.User, s.cfg.MySQL.Password, "")
}

func (s *mysqlBinlogPositionSource) Current() (checkpoint.Position, error) {
	c, err := s.connect()
	if err != nil {
		return checkpoint.Position{}, err
	}
	defer c.Close()

	res, err := c.Execute("SHOW BINARY LOG STATUS")
	if err != nil {
		return checkpoint.Position{}, err
	}

	file, err := res.GetString(0, 0)
	if err != nil {
		return checkpoint.Position{}, err
	}

	p64, err := res.GetUint(0, 1)
	if err != nil {
		return checkpoint.Position{}, err
	}

	return checkpoint.Position{
		File: file,
		Pos:  uint32(p64),
	}, nil
}

func (s *mysqlBinlogPositionSource) Contains(file string) (bool, error) {
	c, err := s.connect()
	if err != nil {
		return false, err
	}
	defer c.Close()

	res, err := c.Execute("SHOW BINARY LOGS")
	if err != nil {
		return false, err
	}
	if res.Resultset == nil {
		return false, fmt.Errorf("SHOW BINARY LOGS returned no result set")
	}
	for row := 0; row < res.RowNumber(); row++ {
		name, err := res.GetString(row, 0)
		if err != nil {
			return false, err
		}
		if name == file {
			return true, nil
		}
	}
	return false, nil
}
