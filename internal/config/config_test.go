package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadCheckpointOnMissingBinlog(t *testing.T) {
	tests := []struct {
		name       string
		checkpoint string
		want       string
		wantErr    string
	}{
		{name: "defaults to fail", checkpoint: "", want: OnMissingBinlogFail},
		{name: "accepts fail", checkpoint: "  onMissingBinlog: fail\n", want: OnMissingBinlogFail},
		{name: "accepts current", checkpoint: "  onMissingBinlog: current\n", want: OnMissingBinlogCurrent},
		{name: "rejects unknown policy", checkpoint: "  onMissingBinlog: ignore\n", wantErr: "checkpoint.onMissingBinlog"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			contents := "mysql:\n  serverId: 1001\ncheckpoint:\n" + tt.checkpoint + "watchers:\n  - name: test\n"
			if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}

			cfg, err := Load(path)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load() error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Checkpoint.OnMissingBinlog != tt.want {
				t.Fatalf("OnMissingBinlog = %q, want %q", cfg.Checkpoint.OnMissingBinlog, tt.want)
			}
		})
	}
}
