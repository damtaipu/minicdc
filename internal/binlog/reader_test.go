package binlog

import (
	"bytes"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dt2/mini-cdc/internal/checkpoint"
	"github.com/dt2/mini-cdc/internal/config"
	"github.com/go-mysql-org/go-mysql/replication"
)

type fakeBinlogPositionSource struct {
	current      checkpoint.Position
	available    bool
	currentCalls int
	containsFile string
}

func (f *fakeBinlogPositionSource) Current() (checkpoint.Position, error) {
	f.currentCalls++
	return f.current, nil
}

func (f *fakeBinlogPositionSource) Contains(file string) (bool, error) {
	f.containsFile = file
	return f.available, nil
}

func testReader(t *testing.T, policy string, source *fakeBinlogPositionSource) (*Reader, *checkpoint.Store) {
	t.Helper()
	store := checkpoint.New(filepath.Join(t.TempDir(), "checkpoint.json"))
	reader := &Reader{
		cfg:       &config.Config{Checkpoint: config.CheckpointConfig{OnMissingBinlog: policy}},
		cp:        store,
		positions: source,
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return reader, store
}

func TestOperation(t *testing.T) {
	tests := []struct {
		name      string
		eventType replication.EventType
		want      string
	}{
		{name: "write rows v0", eventType: replication.WRITE_ROWS_EVENTv0, want: "insert"},
		{name: "write rows v1", eventType: replication.WRITE_ROWS_EVENTv1, want: "insert"},
		{name: "write rows v2", eventType: replication.WRITE_ROWS_EVENTv2, want: "insert"},
		{name: "update rows v0", eventType: replication.UPDATE_ROWS_EVENTv0, want: "update"},
		{name: "update rows v1", eventType: replication.UPDATE_ROWS_EVENTv1, want: "update"},
		{name: "update rows v2", eventType: replication.UPDATE_ROWS_EVENTv2, want: "update"},
		{name: "partial update rows", eventType: replication.PARTIAL_UPDATE_ROWS_EVENT, want: "update"},
		{name: "delete rows v0", eventType: replication.DELETE_ROWS_EVENTv0, want: "delete"},
		{name: "delete rows v1", eventType: replication.DELETE_ROWS_EVENTv1, want: "delete"},
		{name: "delete rows v2", eventType: replication.DELETE_ROWS_EVENTv2, want: "delete"},
		{name: "query", eventType: replication.QUERY_EVENT, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := operation(tt.eventType); got != tt.want {
				t.Fatalf("operation(%s) = %q, want %q", tt.eventType, got, tt.want)
			}
		})
	}
}

func TestStartPositionCreatesInitialCheckpoint(t *testing.T) {
	want := checkpoint.Position{File: "mysql-bin.000010", Pos: 1570}
	source := &fakeBinlogPositionSource{current: want}
	reader, store := testReader(t, config.OnMissingBinlogFail, source)

	got, err := reader.startPosition()
	if err != nil {
		t.Fatalf("startPosition() error = %v", err)
	}
	if got != want {
		t.Fatalf("startPosition() = %+v, want %+v", got, want)
	}
	saved, ok, err := store.Load()
	if err != nil || !ok || saved != want {
		t.Fatalf("saved checkpoint = %+v, ok = %v, error = %v", saved, ok, err)
	}
}

func TestStartPositionKeepsAvailableCheckpoint(t *testing.T) {
	want := checkpoint.Position{File: "mysql-bin.000008", Pos: 9281}
	source := &fakeBinlogPositionSource{available: true}
	reader, store := testReader(t, config.OnMissingBinlogFail, source)
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}

	got, err := reader.startPosition()
	if err != nil {
		t.Fatalf("startPosition() error = %v", err)
	}
	if got != want {
		t.Fatalf("startPosition() = %+v, want %+v", got, want)
	}
	if source.containsFile != want.File {
		t.Fatalf("Contains() file = %q, want %q", source.containsFile, want.File)
	}
	if source.currentCalls != 0 {
		t.Fatalf("Current() calls = %d, want 0", source.currentCalls)
	}
}

func TestStartPositionFailsWhenCheckpointBinlogIsMissing(t *testing.T) {
	original := checkpoint.Position{File: "mysql-bin.000004", Pos: 9281}
	source := &fakeBinlogPositionSource{
		available: false,
		current:   checkpoint.Position{File: "mysql-bin.000010", Pos: 1570},
	}
	reader, store := testReader(t, config.OnMissingBinlogFail, source)
	var logs bytes.Buffer
	reader.logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := store.Save(original); err != nil {
		t.Fatal(err)
	}

	_, err := reader.startPosition()
	if err == nil || !strings.Contains(err.Error(), "CDC STARTUP BLOCKED") {
		t.Fatalf("startPosition() error = %v, want missing binlog error", err)
	}
	if output := logs.String(); !strings.Contains(output, "level=ERROR") ||
		!strings.Contains(output, "CHECKPOINT_BINLOG_MISSING") ||
		!strings.Contains(output, "CDC STARTUP BLOCKED") {
		t.Fatalf("critical alert was not clearly logged: %s", output)
	}
	if source.currentCalls != 0 {
		t.Fatalf("Current() calls = %d, want 0", source.currentCalls)
	}
	saved, ok, loadErr := store.Load()
	if loadErr != nil || !ok || saved != original {
		t.Fatalf("checkpoint changed to %+v, ok = %v, error = %v", saved, ok, loadErr)
	}
}

func TestStartPositionAdvancesWhenPolicyIsCurrent(t *testing.T) {
	original := checkpoint.Position{File: "mysql-bin.000004", Pos: 9281}
	want := checkpoint.Position{File: "mysql-bin.000010", Pos: 1570}
	source := &fakeBinlogPositionSource{available: false, current: want}
	reader, store := testReader(t, config.OnMissingBinlogCurrent, source)
	if err := store.Save(original); err != nil {
		t.Fatal(err)
	}

	got, err := reader.startPosition()
	if err != nil {
		t.Fatalf("startPosition() error = %v", err)
	}
	if got != want {
		t.Fatalf("startPosition() = %+v, want %+v", got, want)
	}
	saved, ok, loadErr := store.Load()
	if loadErr != nil || !ok || saved != want {
		t.Fatalf("saved checkpoint = %+v, ok = %v, error = %v", saved, ok, loadErr)
	}
}
