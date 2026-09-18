package watcher

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/dt2/mini-cdc/internal/config"
)

type Registry struct {
	byTable map[string][]config.WatcherConfig
}

func New(items []config.WatcherConfig) *Registry {
	r := &Registry{byTable: map[string][]config.WatcherConfig{}}
	for _, w := range items {
		k := strings.ToLower(w.Database + "." + w.Table)
		r.byTable[k] = append(r.byTable[k], w)
	}
	return r
}
func (r *Registry) Match(database, table, operation string, before, row map[string]any) []config.WatcherConfig {
	candidates := r.byTable[strings.ToLower(database+"."+table)]
	var out []config.WatcherConfig
	for _, w := range candidates {
		if !containsFold(w.Events, operation) {
			continue
		}
		if operation == "update" && len(w.ChangedFields) > 0 && !anyChanged(before, row, w.ChangedFields) {
			continue
		}
		ok := true
		for _, c := range w.Conditions {
			if !equalLoose(row[c.Field], c.Equals) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, w)
		}
	}
	return out
}
func containsFold(xs []string, v string) bool {
	for _, x := range xs {
		if strings.EqualFold(x, v) {
			return true
		}
	}
	return false
}
func equalLoose(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func anyChanged(before, after map[string]any, fields []string) bool {
	for _, f := range fields {
		if !equalLoose(before[f], after[f]) {
			return true
		}
	}
	return false
}
