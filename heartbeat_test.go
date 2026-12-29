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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
)

type heartbeatTestInterceptor struct {
	interceptor.WorkerInterceptorBase

	timeout     time.Duration
	beats       chan int
	onHeartbeat func(context.Context)
}

func (i *heartbeatTestInterceptor) InterceptActivity(
	_ context.Context,
	next interceptor.ActivityInboundInterceptor,
) interceptor.ActivityInboundInterceptor {
	return &heartbeatTestInbound{
		ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next},
		settings:                       i,
	}
}

type heartbeatTestInbound struct {
	interceptor.ActivityInboundInterceptorBase

	settings *heartbeatTestInterceptor
}

func (i *heartbeatTestInbound) Init(next interceptor.ActivityOutboundInterceptor) error {
	return i.Next.Init(&heartbeatTestOutbound{
		ActivityOutboundInterceptorBase: interceptor.ActivityOutboundInterceptorBase{Next: next},
		settings:                        i.settings,
	})
}

type heartbeatTestOutbound struct {
	interceptor.ActivityOutboundInterceptorBase

	settings *heartbeatTestInterceptor
}

func (i *heartbeatTestOutbound) GetInfo(ctx context.Context) activity.Info {
	info := i.Next.GetInfo(ctx)
	info.HeartbeatTimeout = i.settings.timeout
	return info
}

func (i *heartbeatTestOutbound) RecordHeartbeat(ctx context.Context, details ...any) {
	if i.settings.onHeartbeat != nil {
		i.settings.onHeartbeat(ctx)
	}

	select {
	case i.settings.beats <- len(details):
	default:
	}
}

func TestStartActivityHeartbeat(t *testing.T) {
	const heartbeatTimeout = 100 * time.Millisecond

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	beats := make(chan int, 16)

	env.SetWorkerOptions(worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{
			&heartbeatTestInterceptor{
				timeout: heartbeatTimeout,
				beats:   beats,
			},
		},
	})

	run := func(ctx context.Context) error {
		stop := StartActivityHeartbeat(ctx)
		defer stop()

		select {
		case detailCount := <-beats:
			if detailCount != 0 {
				return fmt.Errorf("initial heartbeat had %d details, want 0", detailCount)
			}
		default:
			return errors.New("expected a heartbeat before StartActivityHeartbeat returned")
		}

		select {
		case detailCount := <-beats:
			if detailCount != 0 {
				return fmt.Errorf("periodic heartbeat had %d details, want 0", detailCount)
			}
		case <-time.After(2 * time.Second):
			return errors.New("timed out waiting for a periodic heartbeat")
		}

		stop()

		// Drain any heartbeats recorded before stop returned.
		for range len(beats) {
			<-beats
		}

		select {
		case <-beats:
			return errors.New("recorded a heartbeat after stop returned")
		case <-time.After(heartbeatTimeout):
			return nil
		}
	}

	env.RegisterActivity(run)
	_, err := env.ExecuteActivity(run)
	require.NoError(t, err)
}

func TestStartActivityHeartbeatStopCancelsInFlightHeartbeat(t *testing.T) {
	const (
		heartbeatTimeout = 100 * time.Millisecond
		waitTimeout      = 2 * time.Second
	)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	heartbeatStarted := make(chan struct{})
	heartbeatFinished := make(chan struct{})
	calls := 0

	env.SetWorkerOptions(worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{
			&heartbeatTestInterceptor{
				timeout: heartbeatTimeout,
				onHeartbeat: func(ctx context.Context) {
					calls++
					if calls != 2 {
						return
					}

					// Let the initial heartbeat return and block the first
					// periodic heartbeat until its context is cancelled.
					close(heartbeatStarted)
					<-ctx.Done()
					close(heartbeatFinished)
				},
			},
		},
	})

	run := func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		stop := StartActivityHeartbeat(ctx)
		defer func() {
			// Release the blocked heartbeat during cleanup even if the
			// helper passes the Activity context to the periodic call.
			cancel()
			stop()
		}()

		select {
		case <-heartbeatStarted:
		case <-time.After(waitTimeout):
			return errors.New("timed out waiting for the periodic heartbeat to start")
		}

		stopped := make(chan struct{})
		go func() {
			stop()
			close(stopped)
		}()

		select {
		case <-stopped:
		case <-time.After(waitTimeout):
			return errors.New("stop did not cancel the in-flight heartbeat")
		}

		select {
		case <-heartbeatFinished:
			return nil
		default:
			return errors.New("stop returned before the in-flight heartbeat finished")
		}
	}

	env.RegisterActivity(run)
	_, err := env.ExecuteActivity(run)
	require.NoError(t, err)
}
