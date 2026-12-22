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
	"sync"
)

// historyMean estimates the NDV of rows non-NULL rows from a sample taken at
// rate. The sample has d distinct values, f1 of them once and f2 of them twice,
// so f1+f2 must not exceed d.
//
// Let C(t) be the number of distinct values after t more samples of the same
// size, so C(-1) = 0, C(0) = d, and the NDV is C(1/rate-1). New values appear at
// the speed C'(t) = f1*F(t), with F(0) = 1 and F'(0) = -r, where r = 2*f2/f1.
// Two curve families for F have one free shape each. The known area of F over
// (-1, 0), which is d/f1, sets the shape, and the area over (0, 1/rate-1) gives
// the prediction. The estimate is the geometric mean of the two predictions.
//
// It has no error bound. It is about 25% high when each value has three rows.
func historyMean(rows, d, f1, f2, rate float64) float64 {
	if f1 == 0 {
		return d
	}
	// A small f2 is mostly noise. Without this correction, f2 = 0 means that new
	// values never slow down, and a few singletons then scale by 1/rate.
	f2 = min(f1*(f2+1)/(f1+1), d-f1)
	more := 1/rate - 1
	if f2 == 0 {
		return min(rows, d+f1*more)
	}
	r, target := 2*f2/f1, d/f1
	w := historyShape(r, target, func(x float64) float64 { return pastLinear(x, r) })
	alpha := 1 - historyShape(r, target, func(x float64) float64 { return pastWeibull(1-x, r, target) })
	linear := min(rows, d+f1*futureLinear(w, r, more))
	weibull := min(rows, d+f1*futureWeibull(alpha, r, more))
	return math.Sqrt(linear * weibull)
}

// historyShape returns the x in [0, 1] at which area(x) is target. Both families
// have the area (e^r-1)/r at 0 and 1/(1-r) at 1, and area increases with x. A
// target outside this range gives the nearer end.
func historyShape(r, target float64, area func(float64) float64) float64 {
	if target <= exprel(r) {
		return 0
	}
	if r < 1 && target >= 1/(1-r) {
		return 1
	}
	lo, hi := 0.0, 1.0
	for range 38 {
		mid := (lo + hi) / 2
		if area(mid) < target {
			lo = mid
		} else {
			hi = mid
		}
	}
	return (lo + hi) / 2
}

// pastLinear is the area over (-1, 0) of F(t) = (1+w*t)^(-r/w).
func pastLinear(w, r float64) float64 {
	v := -math.Log1p(-w) / w
	return v * exprel((r-w)*v)
}

// futureLinear is the area of the same F over (0, more).
func futureLinear(w, r, more float64) float64 {
	g := more
	if w != 0 {
		g = math.Log1p(w*more) / w
	}
	return max(0, min(more, g*exprel((w-r)*g)))
}

// pastWeibull is the area over (-1, 0) of F(t) = exp(r*(1-(1+t)^alpha)/alpha),
// from its series. It stops at enough, because the caller only compares with it.
func pastWeibull(alpha, r, enough float64) float64 {
	if alpha == 0 {
		if r < 1 {
			return 1 / (1 - r)
		}
		return math.Inf(1)
	}
	term, total := 1.0, 1.0
	for step := 1.0; total < enough; step++ {
		term *= r / (1 + step*alpha)
		total += term
		// The remaining terms are below a geometric series with this ratio.
		ratio := r / (1 + (step+1)*alpha)
		if ratio < 1 && term*ratio <= 2e-15*total*(1-ratio) {
			break
		}
	}
	return total
}

// futureWeibull is the area of the same F over (0, more). It integrates over
// u = ln(1+t), and stops early for a large r, where the tail is negligible.
func futureWeibull(alpha, r, more float64) float64 {
	upper := min(math.Log1p(more), 45/max(r-1, 1))
	area := 0.0
	for _, node := range gaussLegendre() {
		u := node.x * upper
		area += node.weight * math.Exp(u-r*u*exprel(alpha*u))
	}
	return max(0, min(more, upper*area))
}

// exprel returns (e^z-1)/z.
func exprel(z float64) float64 {
	switch {
	case z == 0:
		return 1
	case z < 700:
		return math.Expm1(z) / z
	}
	// Expm1 overflows a little above 700.
	return math.Inf(1)
}

type quadratureNode struct{ x, weight float64 }

// gaussLegendre returns the 48 Gauss-Legendre nodes on [0, 1].
var gaussLegendre = sync.OnceValue(func() []quadratureNode {
	const m = 48
	nodes := make([]quadratureNode, 0, m)
	for j := 1; j <= m/2; j++ {
		// Newton's method finds the root of the Legendre polynomial of degree m.
		x := math.Cos(math.Pi * (float64(j) - .25) / (m + .5))
		var slope float64
		for range 12 {
			p, q := 1.0, x
			for k := 2.0; k <= m; k++ {
				p, q = q, ((2*k-1)*x*q-(k-1)*p)/k
			}
			slope = m * (x*q - p) / (x*x - 1)
			x -= q / slope
		}
		weight := 1 / ((1 - x*x) * slope * slope)
		nodes = append(nodes, quadratureNode{(1 - x) / 2, weight}, quadratureNode{(1 + x) / 2, weight})
	}
	return nodes
})
