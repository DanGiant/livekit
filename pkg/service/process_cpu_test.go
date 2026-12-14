// Copyright 2026 LiveKit, Inc.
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

package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProcessCPUPercent(t *testing.T) {
	// half a second of CPU over one second on a 4 core machine is 12.5% of the machine
	require.InDelta(t, 0.125, processCPUPercent(500*time.Millisecond, time.Second, 4), 1e-9)
	// a fully busy single core on a 2 core machine is 50%
	require.InDelta(t, 0.5, processCPUPercent(time.Second, time.Second, 2), 1e-9)
	// no elapsed time or no CPUs gives no share
	require.Zero(t, processCPUPercent(time.Second, 0, 4))
	require.Zero(t, processCPUPercent(time.Second, time.Second, 0))
}

func TestProcessCPUTimeAdvances(t *testing.T) {
	first, ok := processCPUTime()
	if !ok {
		t.Skip("process CPU time not supported on this platform")
	}

	deadline := time.Now().Add(50 * time.Millisecond)
	x := 0
	for time.Now().Before(deadline) {
		x++
	}
	_ = x

	second, ok := processCPUTime()
	require.True(t, ok)
	require.Greater(t, second, first)
}
