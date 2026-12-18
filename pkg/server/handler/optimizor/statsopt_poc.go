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

package optimizor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/server/handler"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/statsopt"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
)

// StatsOptPoCHandler serves the PoC endpoints of per-table auto analyze settings.
type StatsOptPoCHandler struct {
	do *domain.Domain
}

// NewStatsOptPoCHandler creates a StatsOptPoCHandler.
func NewStatsOptPoCHandler(do *domain.Domain) *StatsOptPoCHandler {
	return &StatsOptPoCHandler{do: do}
}

type pocSettingsExecutor interface {
	AlterTableStatsSettings(ctx sessionctx.Context, schema, table ast.CIStr, s *model.StatsSettings) error
	AlterSchemaStatsSettings(ctx sessionctx.Context, schema ast.CIStr, s *model.StatsSettings) error
}

type pocSetRequest struct {
	// Via is ddl, systable or analyze_options.
	Via         string               `json:"via"`
	Level       string               `json:"level"`
	DB          string               `json:"db"`
	Tables      []string             `json:"tables"`
	Limit       int                  `json:"limit"`
	Concurrency int                  `json:"concurrency"`
	Batch       int                  `json:"batch"`
	Settings    *model.StatsSettings `json:"settings"`
}

type pocCreateRequest struct {
	TemplateDB    string `json:"template_db"`
	TemplateTable string `json:"template_table"`
	DBPrefix      string `json:"db_prefix"`
	DBStart       int    `json:"db_start"`
	DBs           int    `json:"dbs"`
	TablePrefix   string `json:"table_prefix"`
	TablesPerDB   int    `json:"tables_per_db"`
	Batch         int    `json:"batch"`
	Concurrency   int    `json:"concurrency"`
}

type pocResult struct {
	Ops        int     `json:"ops"`
	Items      int     `json:"items"`
	Errors     int     `json:"errors"`
	FirstError string  `json:"first_error,omitempty"`
	ElapsedMs  float64 `json:"elapsed_ms"`
	P50Ms      float64 `json:"p50_ms"`
	P99Ms      float64 `json:"p99_ms"`
	MaxMs      float64 `json:"max_ms"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// runOps runs ops with the given concurrency and returns the latency summary.
func runOps(n, concurrency int, op func(i int) (items int, err error)) pocResult {
	concurrency = max(concurrency, 1)
	lat := make([]time.Duration, n)
	var mu sync.Mutex
	res := pocResult{Ops: n}
	start := time.Now()
	ch := make(chan int)
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range ch {
				t := time.Now()
				items, err := op(i)
				lat[i] = time.Since(t)
				mu.Lock()
				res.Items += items
				if err != nil {
					res.Errors++
					if res.FirstError == "" {
						res.FirstError = err.Error()
					}
				}
				mu.Unlock()
			}
		}()
	}
	for i := range n {
		ch <- i
	}
	close(ch)
	wg.Wait()
	res.ElapsedMs = ms(time.Since(start))
	if n > 0 {
		slices.Sort(lat)
		res.P50Ms = ms(lat[n/2])
		res.P99Ms = ms(lat[min(n-1, n*99/100)])
		res.MaxMs = ms(lat[n-1])
	}
	return res
}

func (sh StatsOptPoCHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var (
		data any
		err  error
	)
	switch r.URL.Path {
	case "/poc/statsopt/stats":
		data = sh.stats()
	case "/poc/statsopt/ensure-systables":
		err = statsutil.CallWithSCtx(sh.do.AdvancedSysSessionPool(), func(sctx sessionctx.Context) error {
			return statsopt.EnsureSysTables(context.Background(), sctx)
		})
		data = "ok"
	case "/poc/statsopt/set":
		var req pocSetRequest
		if err = json.NewDecoder(r.Body).Decode(&req); err == nil {
			data, err = sh.set(r.Context(), &req)
		}
	case "/poc/statsopt/create-tables":
		var req pocCreateRequest
		if err = json.NewDecoder(r.Body).Decode(&req); err == nil {
			data, err = sh.createTables(&req)
		}
	default:
		err = errors.Errorf("unknown path %s", r.URL.Path)
	}
	if err != nil {
		handler.WriteError(w, err)
		return
	}
	handler.WriteData(w, data)
}

func (sh StatsOptPoCHandler) stats() map[string]any {
	is := sh.do.InfoSchema()
	start := time.Now()
	resident := 0
	for _, res := range is.ListTablesWithSpecialAttribute(infoschemacontext.StatsSettingsAttribute) {
		resident += len(res.TableInfos)
	}
	listTime := time.Since(start)
	return map[string]any{
		"owner":                  sh.do.StatsHandle().AutoAnalyze().PoCSettingsStats(),
		"node":                   statsopt.NodeStats(),
		"resident_with_settings": resident,
		"resident_list_ms":       ms(listTime),
		"schema_version":         is.SchemaMetaVersion(),
	}
}

// tableIDs resolves names from memory only, so the write cost does not include TableInfo reads.
func tableIDs(ctx context.Context, is infoschema.InfoSchema, db string, names []string, limit int) ([]*model.TableNameInfo, error) {
	all, err := is.SchemaSimpleTableInfos(ctx, ast.NewCIStr(db))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(names) > 0 {
		want := make(map[string]struct{}, len(names))
		for _, n := range names {
			want[ast.NewCIStr(n).L] = struct{}{}
		}
		out := make([]*model.TableNameInfo, 0, len(names))
		for _, t := range all {
			if _, ok := want[t.Name.L]; ok {
				out = append(out, t)
			}
		}
		all = out
	}
	slices.SortFunc(all, func(a, b *model.TableNameInfo) int { return int(a.ID - b.ID) })
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (sh StatsOptPoCHandler) set(ctx context.Context, req *pocSetRequest) (*pocResult, error) {
	st := req.Settings
	if st != nil && st.IsEmpty() {
		st = nil
	}
	pool := sh.do.AdvancedSysSessionPool()
	is := sh.do.InfoSchema()
	schema := ast.NewCIStr(req.DB)
	dbInfo, ok := is.SchemaByName(schema)
	if !ok {
		return nil, errors.Errorf("database %s not found", req.DB)
	}
	exec, _ := sh.do.DDLExecutor().(pocSettingsExecutor)
	if req.Via == "ddl" && exec == nil {
		return nil, errors.New("the DDL executor has no PoC methods")
	}
	var res pocResult
	switch req.Level {
	case "db":
		res = runOps(1, 1, func(int) (int, error) {
			if req.Via == "ddl" {
				return 1, statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
					return exec.AlterSchemaStatsSettings(sctx, schema, st)
				})
			}
			return 1, statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
				return statsopt.WriteDBSetting(sctx, dbInfo.ID, st)
			}, statsutil.FlagWrapTxn)
		})
	case "table":
		tables, err := tableIDs(ctx, is, req.DB, req.Tables, req.Limit)
		if err != nil {
			return nil, err
		}
		if req.Via == "ddl" {
			res = runOps(len(tables), req.Concurrency, func(i int) (int, error) {
				return 1, statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
					return exec.AlterTableStatsSettings(sctx, schema, tables[i].Name, st)
				})
			})
			break
		}
		source := statsopt.SourceSysTable
		if req.Via == statsopt.SourceAnalyzeOptions {
			source = statsopt.SourceAnalyzeOptions
		}
		batch := max(req.Batch, 1)
		n := (len(tables) + batch - 1) / batch
		res = runOps(n, req.Concurrency, func(i int) (int, error) {
			part := tables[i*batch : min(len(tables), (i+1)*batch)]
			return len(part), statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
				for _, t := range part {
					if err := statsopt.WriteTableSetting(sctx, source, t.ID, st); err != nil {
						return err
					}
				}
				return nil
			}, statsutil.FlagWrapTxn)
		})
	default:
		return nil, errors.Errorf("unknown level %q", req.Level)
	}
	return &res, nil
}

func (sh StatsOptPoCHandler) createTables(req *pocCreateRequest) (*pocResult, error) {
	is := sh.do.InfoSchema()
	tpl, err := is.TableInfoByName(ast.NewCIStr(req.TemplateDB), ast.NewCIStr(req.TemplateTable))
	if err != nil {
		return nil, errors.Trace(err)
	}
	pool := sh.do.AdvancedSysSessionPool()
	batch := max(req.Batch, 1)
	perDB := (req.TablesPerDB + batch - 1) / batch
	n := req.DBs * perDB
	return ptr(runOps(n, req.Concurrency, func(i int) (int, error) {
		dbName := fmt.Sprintf("%s%05d", req.DBPrefix, req.DBStart+i/perDB)
		first := (i % perDB) * batch
		last := min(req.TablesPerDB, first+batch)
		infos := make([]*model.TableInfo, 0, last-first)
		for j := first; j < last; j++ {
			ti := tpl.Clone()
			ti.ID = 0
			ti.Name = ast.NewCIStr(fmt.Sprintf("%s%05d", req.TablePrefix, j))
			ti.StatsSettings = nil
			infos = append(infos, ti)
		}
		return len(infos), statsutil.CallWithSCtx(pool, func(sctx sessionctx.Context) error {
			if _, _, err := statsutil.ExecRows(sctx, "CREATE DATABASE IF NOT EXISTS %n", dbName); err != nil {
				return err
			}
			return sh.do.DDLExecutor().BatchCreateTableWithInfo(sctx, ast.NewCIStr(dbName), infos, ddl.WithOnExist(ddl.OnExistIgnore))
		})
	})), nil
}

func ptr[T any](v T) *T { return &v }
