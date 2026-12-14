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
	"runtime"
	"time"

	"github.com/livekit/protocol/logger"
)

const (
	// processCPUSampleInterval is how often the process CPU usage is sampled.
	processCPUSampleInterval = 5 * time.Second
	// processCPUHighRatio is the share of the whole machine (all CPUs) above which the process is logged as busy.
	processCPUHighRatio = 0.3
	// processCPULogInterval rate limits the busy log so a sustained load does not flood the log.
	processCPULogInterval = 30 * time.Second
)

// processCPUPercent returns the share of the whole machine used by the process, in the range [0, 1] per CPU
// (e.g. 0.5 means half of all CPUs were busy with this process over the wall-clock window).
func processCPUPercent(used time.Duration, wall time.Duration, numCPU int) float64 {
	if wall <= 0 || numCPU <= 0 {
		return 0
	}
	return float64(used) / (float64(wall) * float64(numCPU))
}

// processCPUWorker logs when this process uses a large share of the machine, together with the local room and
// goroutine counts, so a CPU spike from the hwstats "high cpu load" log can be attributed to livekit-server or to
// other processes on the machine. Use /debug/pprof for the actual hot spots.
func (s *LivekitServer) processCPUWorker() {
	last, ok := processCPUTime()
	if !ok {
		logger.Infow("process cpu sampling not supported on this platform")
		return
	}
	lastAt := time.Now()
	numCPU := runtime.NumCPU()

	ticker := time.NewTicker(processCPUSampleInterval)
	defer ticker.Stop()

	var lastLogAt time.Time
	for {
		select {
		case <-s.doneChan:
			return
		case now := <-ticker.C:
			cur, ok := processCPUTime()
			if !ok {
				continue
			}
			ratio := processCPUPercent(cur-last, now.Sub(lastAt), numCPU)
			last, lastAt = cur, now

			if ratio < processCPUHighRatio || now.Sub(lastLogAt) < processCPULogInterval {
				continue
			}
			lastLogAt = now
			logger.Infow("process cpu high",
				"processCPU", ratio,
				"numCPU", numCPU,
				"rooms", len(s.roomManager.roomsSnapshot()),
				"goroutines", runtime.NumGoroutine(),
			)
		}
	}
}
