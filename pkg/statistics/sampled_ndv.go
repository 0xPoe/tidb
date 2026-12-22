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

package statistics

import (
	"math"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tipb/go-tipb"
	"go.uber.org/zap"
)

// ndvCounts holds the row counts that the estimate needs besides the sketch. The sketch
// outlives the collector that has them. Size does not affect NDV.
type ndvCounts struct {
	// rows is the number of visible rows in the scan, sampled or not.
	rows int64
	// samples is the number of rows that TiKV sampled for NDV. It includes the
	// rows in which the column is NULL.
	samples int64
	// nulls is the number of rows in which the column is NULL. TiKV counts the
	// NULLs in the sampled rows and scales that count up to rows.
	nulls int64
}

func newSampledFMSketch(pb *tipb.FMSketch, counts ndvCounts) *FMSketch {
	// pb comes from a decoded RowSampleCollector. Unmarshal allocates a message
	// for each sketch entry, so pb is never nil.
	intest.Assert(pb != nil, "protobuf of a sampled NDV sketch is nil")
	hashesByCount := [maxSampleCount][]uint64{pb.Hashset, pb.DoubleHashset, pb.TripleHashset, pb.MultiHashset}
	size := 0
	for _, hashes := range hashesByCount {
		size += len(hashes)
	}
	sketch := &FMSketch{
		hashset: make(map[uint64]uint8, size),
		mask:    pb.Mask, maxSize: MaxSketchSize, ndvCounts: &counts,
	}
	for i, hashes := range hashesByCount {
		for _, hash := range hashes {
			sketch.hashset[hash] = uint8(i + 1)
		}
	}
	return sketch
}

// Sampled reports whether the NDV of s is estimated from sampled rows.
func (s *FMSketch) Sampled() bool {
	return s != nil && s.ndvCounts != nil
}

// NotNullRows returns the non-NULL rows that the ANALYZE of a sampled sketch
// saw. A full-input sketch keeps no row counts, so it returns the sketch's
// NDV, which is at most the non-NULL rows up to the estimation error.
func (s *FMSketch) NotNullRows() int64 {
	switch {
	case s == nil:
		return 0
	case s.ndvCounts != nil:
		return s.ndvCounts.rows - s.ndvCounts.nulls
	}
	return s.NDV()
}

func (s *FMSketch) sampledNDV() int64 {
	counts := s.ndvCounts
	// TiKV sets the sample count even if it sampled no row. The sketch is then
	// empty, and the rate below would be 0.
	if counts.samples == 0 {
		return 0
	}
	d, f1, f2 := s.sampleFrequencies()
	notNullRows := counts.rows - counts.nulls
	// The rate for non-NULL rows is the same, because a random sample has the
	// same NULL share as the table.
	rate := float64(counts.samples) / float64(counts.rows)
	estimate := math.Round(historyMean(float64(notNullRows), d, f1, f2, rate))
	// The NDV cannot exceed the non-NULL rows. The limit on d does not ensure
	// this, because samples includes the NULL rows.
	return min(int64(estimate), notNullRows)
}

// logSampledNDV logs the GEE and HistoryMean estimates from the same sketch, so
// that a test can compare the estimators without the noise of a second sample.
func (s *FMSketch) logSampledNDV(id int64, isColumn bool) {
	if !s.Sampled() || s.ndvCounts.samples == 0 {
		return
	}
	counts := s.ndvCounts
	d, f1, f2 := s.sampleFrequencies()
	gee := math.Round(d + (math.Sqrt(float64(counts.rows)/float64(counts.samples))-1)*f1)
	logutil.BgLogger().Info("sampled NDV estimates",
		zap.Int64("histID", id), zap.Bool("isColumn", isColumn),
		zap.Int64("rows", counts.rows), zap.Int64("samples", counts.samples), zap.Int64("nulls", counts.nulls),
		zap.Uint64("mask", s.mask), zap.Float64("d", d), zap.Float64("f1", f1), zap.Float64("f2", f2),
		zap.Int64("gee", min(int64(gee), counts.rows-counts.nulls)), zap.Int64("historyMean", s.sampledNDV()))
}

// sampleFrequencies returns d, the number of distinct values in the sample, and
// f1 and f2, how many of them the sample has once and twice.
func (s *FMSketch) sampleFrequencies() (d, f1, f2 float64) {
	// A sketch over maxSize keeps about 1/weight of its hashes. weight times a
	// kept count is thus an estimate, and it can exceed the true count.
	weight := float64(s.mask + 1)
	singles, doubles := 0, 0
	for _, count := range s.hashset {
		switch count {
		case 1:
			singles++
		case 2:
			doubles++
		}
	}
	// d cannot exceed the number of sampled rows, and f1 and f2 are parts of d.
	d = min(float64(s.ndvCounts.samples), weight*float64(len(s.hashset)))
	f1 = min(d, weight*float64(singles))
	f2 = min(d-f1, weight*float64(doubles))
	return d, f1, f2
}

// Sampled FM sketch envelope:
//
//	+-----------+------------+-----------------------------+
//	| marker: 0 | version: 2 | RowSampleCollector protobuf |
//	+-----------+------------+-----------------------------+
//	    1 byte      1 byte           variable length
//
// The zero marker is an invalid protobuf tag, so legacy decoders reject it.
// Version 1 did not separate the hashes seen two, three and more times.
const (
	sampledFMSketchMarker     byte = 0
	sampledFMSketchVersion    byte = 2
	sampledFMSketchHeaderSize      = 2
)

func (s *FMSketch) encodeSampled() ([]byte, error) {
	counts := s.ndvCounts
	collector := tipb.RowSampleCollector{
		Count: counts.rows, NdvSampleCount: &counts.samples,
		NullCounts: []int64{counts.nulls},
		FmSketch:   []*tipb.FMSketch{FMSketchToProto(s)},
	}
	data, err := collector.Marshal()
	if err != nil {
		return nil, err
	}
	return append([]byte{sampledFMSketchMarker, sampledFMSketchVersion}, data...), nil
}

func decodeSampledFMSketch(data []byte) (*FMSketch, error) {
	if len(data) < sampledFMSketchHeaderSize || data[1] != sampledFMSketchVersion {
		return nil, errors.New("unsupported sampled NDV sketch format")
	}
	var collector tipb.RowSampleCollector
	if err := collector.Unmarshal(data[sampledFMSketchHeaderSize:]); err != nil {
		return nil, err
	}
	// Protobuf decoding can succeed with missing fields. This envelope requires
	// exactly one sketch and its sample and NULL counts.
	if len(collector.FmSketch) != 1 || collector.NdvSampleCount == nil ||
		len(collector.NullCounts) != 1 {
		return nil, errors.New("invalid sampled NDV sketch payload")
	}
	return newSampledFMSketch(collector.FmSketch[0], ndvCounts{
		rows: collector.Count, samples: *collector.NdvSampleCount, nulls: collector.NullCounts[0],
	}), nil
}
