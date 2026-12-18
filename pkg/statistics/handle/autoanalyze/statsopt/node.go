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

package statsopt

import (
	"sync"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
)

// dumpCapFraction: with the cap dump mode, a node dumps a table delta once it
// reaches this fraction of the table's absolute trigger.
const dumpCapFraction = 0.1

// The delta dump runs on every TiDB node, so every node needs its own view of
// the settings. The ddl_event source has no view on a non-owner node.
var node = struct {
	sync.Mutex
	state *State
}{state: NewState()}

// RefreshNodeView refreshes this node's view, once per dump cycle, in the cap dump mode only.
func RefreshNodeView(sctx sessionctx.Context, is infoschema.InfoSchema) {
	if vardef.PoCStatsOptDump.Load() != "cap" {
		return
	}
	node.Lock()
	defer node.Unlock()
	// The changes do not matter here: the dump reads the view on each decision.
	_, _ = node.state.Refresh(sctx, is)
}

// DumpThreshold returns the delta count at which this node dumps the delta of
// a physical table, or 0 if the cap dump mode does not apply.
func DumpThreshold(is infoschema.InfoSchema, physicalID int64) int64 {
	if vardef.PoCStatsOptDump.Load() != "cap" {
		return 0
	}
	node.Lock()
	defer node.Unlock()
	eff := node.state.Resolve(is, physicalID, Global(0))
	if !eff.AutoAnalyze || eff.MaxChanges <= 0 {
		return 0
	}
	return max(int64(float64(eff.MaxChanges)*dumpCapFraction), 1)
}

// NodeStats returns the refresh stats of this node's view.
func NodeStats() RefreshStats {
	return node.state.Stats()
}
