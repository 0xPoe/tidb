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

package ddl

import (
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
)

// PoC only: DDL jobs that store per-table and per-database statistics settings in the meta.

// pocStatsSettingsEventsEnabled reports whether the PoC jobs publish DDL notifier events.
// Only the source that keeps an owner-side map needs them.
func pocStatsSettingsEventsEnabled() bool {
	return vardef.PoCStatsOptSource.Load() == "ddl_event"
}

// AlterTableStatsSettings submits a job that replaces the stats settings of one table.
func (e *executor) AlterTableStatsSettings(ctx sessionctx.Context, schema, table ast.CIStr, s *model.StatsSettings) error {
	is := e.infoCache.GetLatest()
	dbInfo, ok := is.SchemaByName(schema)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schema)
	}
	tb, err := is.TableByName(e.ctx, schema, table)
	if err != nil {
		return errors.Trace(infoschema.ErrTableNotExists.GenWithStackByArgs(schema, table))
	}
	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       dbInfo.ID,
		TableID:        tb.Meta().ID,
		SchemaName:     dbInfo.Name.L,
		TableName:      tb.Meta().Name.L,
		Type:           model.ActionAlterTableStatsOptions,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: ctx.GetSessionVars().CDCWriteSource,
		SQLMode:        ctx.GetSessionVars().SQLMode,
	}
	return errors.Trace(e.doDDLJob2(ctx, job, &model.StatsSettingsArgs{Settings: s}))
}

// AlterSchemaStatsSettings submits a job that replaces the stats settings of one database.
func (e *executor) AlterSchemaStatsSettings(ctx sessionctx.Context, schema ast.CIStr, s *model.StatsSettings) error {
	is := e.infoCache.GetLatest()
	dbInfo, ok := is.SchemaByName(schema)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schema)
	}
	job := &model.Job{
		Version:        model.GetJobVerInUse(),
		SchemaID:       dbInfo.ID,
		SchemaName:     dbInfo.Name.L,
		Type:           model.ActionModifySchemaStatsSettings,
		BinlogInfo:     &model.HistoryInfo{},
		CDCWriteSource: ctx.GetSessionVars().CDCWriteSource,
		SQLMode:        ctx.GetSessionVars().SQLMode,
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{
			Database: dbInfo.Name.L,
			Table:    model.InvolvingAll,
		}},
	}
	return errors.Trace(e.doDDLJob2(ctx, job, &model.StatsSettingsArgs{Settings: s}))
}

func (w *worker) onAlterTableStatsSettings(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetStatsSettingsArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if args.Settings.IsEmpty() {
		tblInfo.StatsSettings = nil
	} else {
		tblInfo.StatsSettings = args.Settings
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if pocStatsSettingsEventsEnabled() {
		if err := asyncNotifyEvent(jobCtx, notifier.NewAlterTableStatsSettingsEvent(tblInfo), job, noSubJob, w.sess); err != nil {
			return ver, errors.Trace(err)
		}
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) onModifySchemaStatsSettings(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetStatsSettingsArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	dbInfo, err := checkSchemaExistAndCancelNotExistJob(jobCtx.metaMut, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if args.Settings.IsEmpty() {
		dbInfo.StatsSettings = nil
	} else {
		dbInfo.StatsSettings = args.Settings
	}
	if err = jobCtx.metaMut.UpdateDatabase(dbInfo); err != nil {
		return ver, errors.Trace(err)
	}
	if ver, err = updateSchemaVersion(jobCtx, job); err != nil {
		return ver, errors.Trace(err)
	}
	if pocStatsSettingsEventsEnabled() {
		if err := asyncNotifyEvent(jobCtx, notifier.NewModifySchemaStatsSettingsEvent(dbInfo), job, noSubJob, w.sess); err != nil {
			return ver, errors.Trace(err)
		}
	}
	job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, dbInfo)
	return ver, nil
}
