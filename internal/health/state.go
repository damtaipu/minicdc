package health

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type State struct {
	mu              sync.RWMutex
	StartedAt       time.Time `json:"startedAt"`
	MySQLConnected  bool      `json:"mysqlConnected"`
	BinlogStreaming bool      `json:"binlogStreaming"`
	RabbitConnected bool      `json:"rabbitConnected"`
	LastEventAt     time.Time `json:"lastEventAt,omitempty"`
	LastPublishedAt time.Time `json:"lastPublishedAt,omitempty"`
	LastHeartbeatAt time.Time `json:"lastHeartbeatAt,omitempty"`
	Checkpoint      string    `json:"checkpoint,omitempty"`
	EventsReceived  uint64    `json:"eventsReceived"`
	EventsMatched   uint64    `json:"eventsMatched"`
	EventsPublished uint64    `json:"eventsPublished"`
	EventsFailed    uint64    `json:"eventsFailed"`
	LastError       string    `json:"lastError,omitempty"`
}

type snapshot struct {
	StartedAt       time.Time `json:"startedAt"`
	MySQLConnected  bool      `json:"mysqlConnected"`
	BinlogStreaming bool      `json:"binlogStreaming"`
	RabbitConnected bool      `json:"rabbitConnected"`
	LastEventAt     time.Time `json:"lastEventAt,omitempty"`
	LastPublishedAt time.Time `json:"lastPublishedAt,omitempty"`
	LastHeartbeatAt time.Time `json:"lastHeartbeatAt,omitempty"`
	Checkpoint      string    `json:"checkpoint,omitempty"`
	EventsReceived  uint64    `json:"eventsReceived"`
	EventsMatched   uint64    `json:"eventsMatched"`
	EventsPublished uint64    `json:"eventsPublished"`
	EventsFailed    uint64    `json:"eventsFailed"`
	LastError       string    `json:"lastError,omitempty"`
}

func New() *State                       { return &State{StartedAt: time.Now()} }
func (s *State) Update(fn func(*State)) { s.mu.Lock(); defer s.mu.Unlock(); fn(s) }
func (s *State) snapshot() snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return snapshot{
		StartedAt:       s.StartedAt,
		MySQLConnected:  s.MySQLConnected,
		BinlogStreaming: s.BinlogStreaming,
		RabbitConnected: s.RabbitConnected,
		LastEventAt:     s.LastEventAt,
		LastPublishedAt: s.LastPublishedAt,
		LastHeartbeatAt: s.LastHeartbeatAt,
		Checkpoint:      s.Checkpoint,
		EventsReceived:  s.EventsReceived,
		EventsMatched:   s.EventsMatched,
		EventsPublished: s.EventsPublished,
		EventsFailed:    s.EventsFailed,
		LastError:       s.LastError,
	}
}
func (s *State) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "UP", "uptimeSeconds": uint64(time.Since(s.StartedAt).Seconds())})
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		snap := s.snapshot()
		code := http.StatusOK
		status := "UP"
		if !snap.MySQLConnected || !snap.BinlogStreaming || !snap.RabbitConnected {
			code = http.StatusServiceUnavailable
			status = "DOWN"
		}
		writeJSON(w, code, map[string]any{"status": status, "mysql": snap.MySQLConnected, "binlogStreaming": snap.BinlogStreaming, "rabbitmq": snap.RabbitConnected, "lastHeartbeatAt": snap.LastHeartbeatAt, "lastError": snap.LastError})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) { snap := s.snapshot(); writeJSON(w, http.StatusOK, snap) })
	return mux
}
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
