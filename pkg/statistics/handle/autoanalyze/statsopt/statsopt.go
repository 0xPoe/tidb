// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package statsopt is a PoC of per-table and per-database auto analyze settings.
// It loads the settings from one of several sources, detects what changed since the
// last applied snapshot, and resolves the effective settings of a physical table.
package statsopt

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/tikv/client-go/v2/oracle"
)

// Source names, the values of tidb_poc_statsopt_source.
const (
	SourceNone           = "none"
	SourceDDLResident    = "ddl_resident"
	SourceDDLEvent       = "ddl_event"
	SourceSysTable       = "systable"
	SourceAnalyzeOptions = "analyze_options"
	SourceHybrid         = "hybrid"
)

// readOverlap is how far back an incremental read of a system table looks.
// A writer stamps a row with its start TS, so a row can commit after a reader
// already read past that TS. The overlap must be longer than any writer txn.
const readOverlap = 10 * time.Minute

// Effective is the resolved auto analyze setting of one table.
type Effective struct {
	AutoAnalyze bool
	Ratio       float64
	MaxChanges  int64
	MinInterval time.Duration
}

// Global returns the global defaults.
func Global(ratio float64) Effective {
	return Effective{
		AutoAnalyze: true,
		Ratio:       ratio,
		MaxChanges:  vardef.PoCAutoAnalyzeMaxChanges.Load(),
		MinInterval: time.Duration(vardef.PoCAutoAnalyzeMinInterval.Load()) * time.Second,
	}
}

func (e *Effective) apply(s *model.StatsSettings) {
	if s == nil {
		return
	}
	if s.AutoAnalyze != nil {
		e.AutoAnalyze = *s.AutoAnalyze
	}
	if s.AutoAnalyzeRatio != nil {
		e.Ratio = *s.AutoAnalyzeRatio
	}
	if s.AutoAnalyzeMaxChanges != nil {
		e.MaxChanges = *s.AutoAnalyzeMaxChanges
	}
	if s.AutoAnalyzeMinInterval != nil {
		e.MinInterval = time.Duration(*s.AutoAnalyzeMinInterval) * time.Second
	}
}

// Threshold returns the number of changes that triggers an auto analyze of a table
// with rows rows, under the trigger formula in use. It returns +Inf if nothing triggers.
func (e *Effective) Threshold(rows float64) float64 {
	switch vardef.PoCStatsOptTrigger.Load() {
	case "pg":
		// PostgreSQL style: base + scale * rows. The cap acts as the base.
		if e.Ratio <= 0 && e.MaxChanges <= 0 {
			return math.Inf(1)
		}
		return float64(e.MaxChanges) + e.Ratio*rows
	case "sqrt":
		// SQL Server 2016 style: min(ratio * rows, sqrt(1000 * rows)).
		if e.Ratio <= 0 {
			return math.Inf(1)
		}
		return math.Min(e.Ratio*rows, math.Sqrt(1000*rows))
	default:
		// ratio OR cap: the smaller threshold wins. Each can be off.
		t := math.Inf(1)
		if e.Ratio > 0 {
			t = e.Ratio * rows
		}
		if e.MaxChanges > 0 && float64(e.MaxChanges) < t {
			t = float64(e.MaxChanges)
		}
		return t
	}
}

// RefreshStats records the cost of the refreshes, for the PoC report.
type RefreshStats struct {
	Source            string        `json:"source"`
	Count             int64         `json:"count"`
	LastDuration      time.Duration `json:"last_duration"`
	MaxDuration       time.Duration `json:"max_duration"`
	TotalDuration     time.Duration `json:"total_duration"`
	Tables            int           `json:"tables"`
	DBs               int           `json:"dbs"`
	LastRowsRead      int           `json:"last_rows_read"`
	LastChangedTables int           `json:"last_changed_tables"`
	LastChangedDBs    int           `json:"last_changed_dbs"`
	LastReevaluated   int           `json:"last_reevaluated"`
	LastReevalTime    time.Duration `json:"last_reeval_time"`
	MaxReevalTime     time.Duration `json:"max_reeval_time"`
	TotalReevaluated  int64         `json:"total_reevaluated"`
	EventsHandled     int64         `json:"events_handled"`
	FullBuilds        int64         `json:"full_builds"`
	LastError         string        `json:"last_error,omitempty"`
}

// State keeps the settings the queue applied last. The queue lock guards all fields
// except the stats, which the HTTP handler reads.
type State struct {
	source string
	tables map[int64]*model.StatsSettings
	dbs    map[int64]*model.StatsSettings

	// Incremental reads of the system tables.
	lastTableReadTS uint64
	lastDBReadTS    uint64

	// The ddl_event source: the full build fills the maps, events keep them current.
	eventReady    bool
	pendingTables map[int64]struct{}
	pendingDBs    map[int64]struct{}

	statsMu sync.Mutex
	stats   RefreshStats
}

// NewState creates a State.
func NewState() *State {
	return &State{
		source:        SourceNone,
		tables:        map[int64]*model.StatsSettings{},
		dbs:           map[int64]*model.StatsSettings{},
		pendingTables: map[int64]struct{}{},
		pendingDBs:    map[int64]struct{}{},
	}
}

// Source returns the source of the applied snapshot.
func (s *State) Source() string { return s.source }

// Empty reports whether no table or database has a setting.
func (s *State) Empty() bool { return len(s.tables) == 0 && len(s.dbs) == 0 }

// Stats returns a copy of the refresh stats.
func (s *State) Stats() RefreshStats {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	return s.stats
}

// RecordReevaluation records the cost of re-evaluating the changed tables.
func (s *State) RecordReevaluation(n int, d time.Duration) {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	s.stats.LastReevaluated = n
	s.stats.LastReevalTime = d
	s.stats.TotalReevaluated += int64(n)
	if d > s.stats.MaxReevalTime {
		s.stats.MaxReevalTime = d
	}
}

// Changes lists what changed since the last applied snapshot.
type Changes struct {
	Tables map[int64]struct{}
	DBs    map[int64]struct{}
	// NeedFullBuild asks the queue to rebuild, because the source cannot report changes yet.
	NeedFullBuild bool
}

// Empty reports whether nothing changed.
func (c *Changes) Empty() bool {
	return len(c.Tables) == 0 && len(c.DBs) == 0 && !c.NeedFullBuild
}

func newChanges() *Changes {
	return &Changes{Tables: map[int64]struct{}{}, DBs: map[int64]struct{}{}}
}

// Refresh loads the settings from the current source and returns what changed.
// The snapshot advances only when the load succeeds.
func (s *State) Refresh(sctx sessionctx.Context, is infoschema.InfoSchema) (*Changes, error) {
	start := time.Now()
	source := vardef.PoCStatsOptSource.Load()
	changes := newChanges()
	rowsRead := 0
	var err error
	if source != s.source {
		// Everything that had a setting under the old source must be re-evaluated.
		for id := range s.tables {
			changes.Tables[id] = struct{}{}
		}
		for id := range s.dbs {
			changes.DBs[id] = struct{}{}
		}
		s.tables = map[int64]*model.StatsSettings{}
		s.dbs = map[int64]*model.StatsSettings{}
		s.lastTableReadTS, s.lastDBReadTS = 0, 0
		s.eventReady = false
		s.pendingTables = map[int64]struct{}{}
		s.pendingDBs = map[int64]struct{}{}
		s.source = source
	}
	switch source {
	case SourceNone:
	case SourceDDLResident:
		s.refreshTablesFromResident(is, changes)
		s.refreshDBsFromInfoSchema(is, changes)
	case SourceDDLEvent:
		if !s.eventReady {
			changes.NeedFullBuild = true
			break
		}
		for id := range s.pendingTables {
			changes.Tables[id] = struct{}{}
		}
		for id := range s.pendingDBs {
			changes.DBs[id] = struct{}{}
		}
		s.pendingTables = map[int64]struct{}{}
		s.pendingDBs = map[int64]struct{}{}
	case SourceSysTable, SourceAnalyzeOptions:
		var n int
		n, err = s.refreshTablesFromSysTable(sctx, source, changes)
		rowsRead += n
		if err == nil {
			n, err = s.refreshDBsFromSysTable(sctx, changes)
			rowsRead += n
		}
	case SourceHybrid:
		var n int
		n, err = s.refreshTablesFromSysTable(sctx, SourceSysTable, changes)
		rowsRead += n
		s.refreshDBsFromInfoSchema(is, changes)
	}
	d := time.Since(start)
	s.statsMu.Lock()
	s.stats.Count++
	s.stats.LastDuration = d
	s.stats.TotalDuration += d
	if d > s.stats.MaxDuration {
		s.stats.MaxDuration = d
	}
	s.stats.LastRowsRead = rowsRead
	s.stats.Source = s.source
	s.stats.Tables = len(s.tables)
	s.stats.DBs = len(s.dbs)
	s.stats.LastChangedTables = len(changes.Tables)
	s.stats.LastChangedDBs = len(changes.DBs)
	if err != nil {
		s.stats.LastError = err.Error()
	}
	s.statsMu.Unlock()
	return changes, err
}

func settingsEqual(a, b *model.StatsSettings) bool {
	if a == nil || b == nil {
		return a == b
	}
	return eqBool(a.AutoAnalyze, b.AutoAnalyze) && eqF(a.AutoAnalyzeRatio, b.AutoAnalyzeRatio) &&
		eqI(a.AutoAnalyzeMaxChanges, b.AutoAnalyzeMaxChanges) && eqI(a.AutoAnalyzeMinInterval, b.AutoAnalyzeMinInterval) &&
		a.Policy == b.Policy
}

func eqBool(a, b *bool) bool { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }
func eqF(a, b *float64) bool { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }
func eqI(a, b *int64) bool   { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }

// setTable updates one table entry and records a change. Only when-fields matter to the queue.
func (s *State) setTable(id int64, st *model.StatsSettings, changes *Changes) {
	if !st.HasWhenFields() {
		st = nil
	}
	old := s.tables[id]
	if settingsEqual(old, st) {
		return
	}
	if st == nil {
		delete(s.tables, id)
	} else {
		s.tables[id] = st
	}
	changes.Tables[id] = struct{}{}
}

func (s *State) setDB(id int64, st *model.StatsSettings, changes *Changes) {
	if !st.HasWhenFields() {
		st = nil
	}
	old := s.dbs[id]
	if settingsEqual(old, st) {
		return
	}
	if st == nil {
		delete(s.dbs, id)
	} else {
		s.dbs[id] = st
	}
	changes.DBs[id] = struct{}{}
}

func (s *State) refreshTablesFromResident(is infoschema.InfoSchema, changes *Changes) {
	seen := make(map[int64]struct{}, len(s.tables))
	for _, res := range is.ListTablesWithSpecialAttribute(infoschemacontext.StatsSettingsAttribute) {
		for _, ti := range res.TableInfos {
			seen[ti.ID] = struct{}{}
			s.setTable(ti.ID, ti.StatsSettings, changes)
		}
	}
	for id := range s.tables {
		if _, ok := seen[id]; !ok {
			s.setTable(id, nil, changes)
		}
	}
}

func (s *State) refreshDBsFromInfoSchema(is infoschema.InfoSchema, changes *Changes) {
	seen := make(map[int64]struct{}, len(s.dbs))
	for _, db := range is.AllSchemas() {
		if db.StatsSettings.HasWhenFields() {
			seen[db.ID] = struct{}{}
			s.setDB(db.ID, db.StatsSettings, changes)
		}
	}
	for id := range s.dbs {
		if _, ok := seen[id]; !ok {
			s.setDB(id, nil, changes)
		}
	}
}

// Columns of the PoC system tables, in the order the readers expect.
const settingCols = "auto_analyze, auto_analyze_ratio, auto_analyze_max_changes, auto_analyze_min_interval"

func rowSettings(row chunk.Row, first int) *model.StatsSettings {
	st := &model.StatsSettings{}
	if !row.IsNull(first) {
		v := row.GetInt64(first) != 0
		st.AutoAnalyze = &v
	}
	if !row.IsNull(first + 1) {
		v := row.GetFloat64(first + 1)
		st.AutoAnalyzeRatio = &v
	}
	if !row.IsNull(first + 2) {
		v := row.GetInt64(first + 2)
		st.AutoAnalyzeMaxChanges = &v
	}
	if !row.IsNull(first + 3) {
		v := row.GetInt64(first + 3)
		st.AutoAnalyzeMinInterval = &v
	}
	return st
}

// currentTS does not start a txn, so a caller outside a txn can use it.
// The read overlap covers rows that commit between this TS and the read snapshot.
func currentTS(sctx sessionctx.Context) (uint64, error) {
	ver, err := sctx.GetStore().CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return ver.Ver, nil
}

func readFromTS(last uint64) uint64 {
	if last == 0 {
		return 0
	}
	ts := oracle.GetTimeFromTS(last).Add(-readOverlap)
	return oracle.GoTimeToTS(ts)
}

func (s *State) refreshTablesFromSysTable(sctx sessionctx.Context, source string, changes *Changes) (int, error) {
	readTS, err := currentTS(sctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	full := s.lastTableReadTS == 0
	var sql string
	if source == SourceAnalyzeOptions {
		sql = "SELECT table_id, " + settingCols + " FROM mysql.analyze_options WHERE settings_version > %?"
	} else {
		sql = "SELECT table_id, " + settingCols + " FROM mysql.stats_table_options WHERE version > %?"
	}
	rows, _, err := statsutil.ExecRows(sctx, sql, readFromTS(s.lastTableReadTS))
	if err != nil {
		return 0, errors.Trace(err)
	}
	if full {
		seen := make(map[int64]struct{}, len(rows))
		for _, row := range rows {
			seen[row.GetInt64(0)] = struct{}{}
		}
		for id := range s.tables {
			if _, ok := seen[id]; !ok {
				s.setTable(id, nil, changes)
			}
		}
	}
	for _, row := range rows {
		s.setTable(row.GetInt64(0), rowSettings(row, 1), changes)
	}
	s.lastTableReadTS = readTS
	return len(rows), nil
}

func (s *State) refreshDBsFromSysTable(sctx sessionctx.Context, changes *Changes) (int, error) {
	readTS, err := currentTS(sctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	rows, _, err := statsutil.ExecRows(sctx,
		"SELECT db_id, "+settingCols+" FROM mysql.stats_db_options WHERE version > %?", readFromTS(s.lastDBReadTS))
	if err != nil {
		return 0, errors.Trace(err)
	}
	for _, row := range rows {
		s.setDB(row.GetInt64(0), rowSettings(row, 1), changes)
	}
	s.lastDBReadTS = readTS
	return len(rows), nil
}

// ObserveTableInfo is called by the full build for every table it reads from the meta.
// The ddl_event source fills its map from it, so it needs no extra read.
func (s *State) ObserveTableInfo(ti *model.TableInfo) {
	if s.source != SourceDDLEvent || !ti.StatsSettings.HasWhenFields() {
		return
	}
	s.tables[ti.ID] = ti.StatsSettings
}

// BeginFullBuild resets the ddl_event map before a full build.
func (s *State) BeginFullBuild(is infoschema.InfoSchema) {
	s.statsMu.Lock()
	s.stats.FullBuilds++
	s.statsMu.Unlock()
	if s.source != SourceDDLEvent {
		return
	}
	s.tables = map[int64]*model.StatsSettings{}
	s.dbs = map[int64]*model.StatsSettings{}
	for _, db := range is.AllSchemas() {
		if db.StatsSettings.HasWhenFields() {
			s.dbs[db.ID] = db.StatsSettings
		}
	}
	s.pendingTables = map[int64]struct{}{}
	s.pendingDBs = map[int64]struct{}{}
}

// EndFullBuild marks the ddl_event map as complete.
func (s *State) EndFullBuild() {
	if s.source == SourceDDLEvent {
		s.eventReady = true
	}
}

// HandleTableEvent applies a table settings event (ddl_event source only).
func (s *State) HandleTableEvent(ti *model.TableInfo) {
	s.statsMu.Lock()
	s.stats.EventsHandled++
	s.statsMu.Unlock()
	if s.source != SourceDDLEvent || !s.eventReady {
		return
	}
	st := ti.StatsSettings
	if !st.HasWhenFields() {
		st = nil
	}
	if settingsEqual(s.tables[ti.ID], st) {
		return
	}
	if st == nil {
		delete(s.tables, ti.ID)
	} else {
		s.tables[ti.ID] = st
	}
	s.pendingTables[ti.ID] = struct{}{}
}

// HandleDBEvent applies a database settings event (ddl_event source only).
func (s *State) HandleDBEvent(dbID int64, st *model.StatsSettings) {
	s.statsMu.Lock()
	s.stats.EventsHandled++
	s.statsMu.Unlock()
	if s.source != SourceDDLEvent || !s.eventReady {
		return
	}
	if !st.HasWhenFields() {
		st = nil
	}
	if settingsEqual(s.dbs[dbID], st) {
		return
	}
	if st == nil {
		delete(s.dbs, dbID)
	} else {
		s.dbs[dbID] = st
	}
	s.pendingDBs[dbID] = struct{}{}
}

// MoveTable moves the setting of a table whose ID changed, for example by TRUNCATE.
// For the DDL sources the new TableInfo already carries the setting; the event
// source must move its own entry.
func (s *State) MoveTable(oldID, newID int64) {
	if s.source != SourceDDLEvent {
		return
	}
	if st, ok := s.tables[oldID]; ok {
		delete(s.tables, oldID)
		s.tables[newID] = st
		s.pendingTables[newID] = struct{}{}
	}
}

// DropTable forgets a dropped table.
func (s *State) DropTable(id int64) {
	if s.source == SourceDDLEvent {
		delete(s.tables, id)
	}
}

// LogicalTableID maps a partition ID to its table ID. Memory only.
func LogicalTableID(is infoschema.InfoSchema, physicalID int64) int64 {
	if tid, ok := is.TableIDByPartitionID(physicalID); ok {
		return tid
	}
	return physicalID
}

// Resolve returns the effective setting of a physical table: table > database > global.
func (s *State) Resolve(is infoschema.InfoSchema, physicalID int64, global Effective) Effective {
	eff := global
	if s.Empty() {
		return eff
	}
	tableID := LogicalTableID(is, physicalID)
	if len(s.dbs) > 0 {
		if item, ok := is.TableItemByID(tableID); ok {
			if db, ok := is.SchemaByName(item.DBName); ok {
				eff.apply(s.dbs[db.ID])
			}
		}
	}
	eff.apply(s.tables[tableID])
	return eff
}

// EnsureSysTables creates the PoC system tables and columns. Idempotent.
func EnsureSysTables(ctx context.Context, sctx sessionctx.Context) error {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnStats)
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS mysql.stats_table_options (
			table_id BIGINT NOT NULL PRIMARY KEY,
			auto_analyze TINYINT NULL,
			auto_analyze_ratio DOUBLE NULL,
			auto_analyze_max_changes BIGINT NULL,
			auto_analyze_min_interval BIGINT NULL,
			version BIGINT UNSIGNED NOT NULL DEFAULT 0,
			KEY idx_ver (version))`,
		`CREATE TABLE IF NOT EXISTS mysql.stats_db_options (
			db_id BIGINT NOT NULL PRIMARY KEY,
			auto_analyze TINYINT NULL,
			auto_analyze_ratio DOUBLE NULL,
			auto_analyze_max_changes BIGINT NULL,
			auto_analyze_min_interval BIGINT NULL,
			version BIGINT UNSIGNED NOT NULL DEFAULT 0,
			KEY idx_ver (version))`,
		`ALTER TABLE mysql.analyze_options
			ADD COLUMN IF NOT EXISTS auto_analyze TINYINT NULL,
			ADD COLUMN IF NOT EXISTS auto_analyze_ratio DOUBLE NULL,
			ADD COLUMN IF NOT EXISTS auto_analyze_max_changes BIGINT NULL,
			ADD COLUMN IF NOT EXISTS auto_analyze_min_interval BIGINT NULL,
			ADD COLUMN IF NOT EXISTS settings_version BIGINT UNSIGNED NOT NULL DEFAULT 0`,
		`ALTER TABLE mysql.analyze_options ADD INDEX IF NOT EXISTS idx_settings_ver (settings_version)`,
	}
	for _, sql := range stmts {
		if _, _, err := statsutil.ExecRowsWithCtx(ctx, sctx, sql); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func nullable[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func boolArg(p *bool) any {
	if p == nil {
		return nil
	}
	if *p {
		return 1
	}
	return 0
}

// WriteTableSetting writes one table row of a system table source. sctx must be in a txn.
func WriteTableSetting(sctx sessionctx.Context, source string, tableID int64, st *model.StatsSettings) error {
	ts, err := statsutil.GetStartTS(sctx)
	if err != nil {
		return errors.Trace(err)
	}
	if st == nil {
		st = &model.StatsSettings{}
	}
	args := []any{tableID, boolArg(st.AutoAnalyze), nullable(st.AutoAnalyzeRatio), nullable(st.AutoAnalyzeMaxChanges), nullable(st.AutoAnalyzeMinInterval), ts}
	if source == SourceAnalyzeOptions {
		_, err = statsutil.Exec(sctx, `INSERT INTO mysql.analyze_options (table_id, `+settingCols+`, settings_version) VALUES (%?, %?, %?, %?, %?, %?)
			ON DUPLICATE KEY UPDATE auto_analyze = VALUES(auto_analyze), auto_analyze_ratio = VALUES(auto_analyze_ratio),
			auto_analyze_max_changes = VALUES(auto_analyze_max_changes), auto_analyze_min_interval = VALUES(auto_analyze_min_interval),
			settings_version = VALUES(settings_version)`, args...)
	} else {
		// A row with all settings NULL stays as a tombstone, so incremental readers see the removal.
		_, err = statsutil.Exec(sctx, `REPLACE INTO mysql.stats_table_options (table_id, `+settingCols+`, version) VALUES (%?, %?, %?, %?, %?, %?)`, args...)
	}
	return errors.Trace(err)
}

// WriteDBSetting writes one database row. sctx must be in a txn.
func WriteDBSetting(sctx sessionctx.Context, dbID int64, st *model.StatsSettings) error {
	ts, err := statsutil.GetStartTS(sctx)
	if err != nil {
		return errors.Trace(err)
	}
	if st == nil {
		st = &model.StatsSettings{}
	}
	_, err = statsutil.Exec(sctx, `REPLACE INTO mysql.stats_db_options (db_id, `+settingCols+`, version) VALUES (%?, %?, %?, %?, %?, %?)`,
		dbID, boolArg(st.AutoAnalyze), nullable(st.AutoAnalyzeRatio), nullable(st.AutoAnalyzeMaxChanges), nullable(st.AutoAnalyzeMinInterval), ts)
	return errors.Trace(err)
}

// RekeyTable moves a system table row to a new table ID, for example after TRUNCATE.
// It runs in the stats DDL handler txn, which also consumes the event.
func RekeyTable(sctx sessionctx.Context, oldID, newID int64) error {
	switch vardef.PoCStatsOptSource.Load() {
	case SourceSysTable, SourceHybrid, SourceAnalyzeOptions:
	default:
		return nil
	}
	ts, err := statsutil.GetStartTS(sctx)
	if err != nil {
		return errors.Trace(err)
	}
	switch vardef.PoCStatsOptSource.Load() {
	case SourceSysTable, SourceHybrid:
		// Keep a tombstone for the old ID so incremental readers drop it.
		if _, err = statsutil.Exec(sctx, `INSERT INTO mysql.stats_table_options (table_id, `+settingCols+`, version)
			SELECT %?, `+settingCols+`, %? FROM mysql.stats_table_options WHERE table_id = %?
			ON DUPLICATE KEY UPDATE auto_analyze = VALUES(auto_analyze), auto_analyze_ratio = VALUES(auto_analyze_ratio),
			auto_analyze_max_changes = VALUES(auto_analyze_max_changes), auto_analyze_min_interval = VALUES(auto_analyze_min_interval),
			version = VALUES(version)`, newID, ts, oldID); err != nil {
			return errors.Trace(err)
		}
		_, err = statsutil.Exec(sctx, `UPDATE mysql.stats_table_options SET auto_analyze = NULL, auto_analyze_ratio = NULL,
			auto_analyze_max_changes = NULL, auto_analyze_min_interval = NULL, version = %? WHERE table_id = %?`, ts, oldID)
	case SourceAnalyzeOptions:
		if _, err = statsutil.Exec(sctx, `INSERT INTO mysql.analyze_options (table_id, `+settingCols+`, settings_version)
			SELECT %?, `+settingCols+`, %? FROM mysql.analyze_options WHERE table_id = %?
			ON DUPLICATE KEY UPDATE auto_analyze = VALUES(auto_analyze), auto_analyze_ratio = VALUES(auto_analyze_ratio),
			auto_analyze_max_changes = VALUES(auto_analyze_max_changes), auto_analyze_min_interval = VALUES(auto_analyze_min_interval),
			settings_version = VALUES(settings_version)`, newID, ts, oldID); err != nil {
			return errors.Trace(err)
		}
	}
	return errors.Trace(err)
}
