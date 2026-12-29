/*
 * Copyright 2026 Zigflow authors <https://github.com/zigflow/helpers/graphs/contributors>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package temporal

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
)

// StartActivityHeartbeat records heartbeats without details for a Temporal
// Activity. Pass the Activity's context as ctx.
//
// It calls activity.RecordHeartbeat once before returning, then calls it in
// a background goroutine every 30 seconds or half the configured heartbeat
// timeout, whichever is shorter. The SDK may throttle delivery to Temporal.
//
// The goroutine exits when ctx is cancelled or the returned stop function is
// called. The stop function waits for the goroutine to exit. Defer it when
// starting the helper:
//
//	stopHeartbeat := StartActivityHeartbeat(ctx)
//	defer stopHeartbeat()
func StartActivityHeartbeat(ctx context.Context) func() {
	info := activity.GetInfo(ctx)

	heartbeatCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	heartbeatInterval := 30 * time.Second
	if timeout := info.HeartbeatTimeout; timeout > 0 {
		heartbeatInterval = min(heartbeatInterval, max(timeout/2, time.Nanosecond))
	}

	activity.RecordHeartbeat(ctx)

	go func() {
		defer close(done)

		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-heartbeatCtx.Done():
				return

			case <-ticker.C:
				activity.RecordHeartbeat(heartbeatCtx)
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
