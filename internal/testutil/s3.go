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

package testutil

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// FakeS3 records requests to a local S3 test server.
type FakeS3 struct {
	*httptest.Server

	mu       sync.Mutex
	requests []*http.Request
}

// NewFakeS3 starts a local server that accepts bucket HEAD requests.
// Object HEAD requests return 404 so the storage driver follows them with a PUT.
func NewFakeS3(t *testing.T, bucket string) *FakeS3 {
	t.Helper()

	bucketPath := "/" + bucket
	f := &FakeS3{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.requests = append(f.requests, r.Clone(context.Background()))
		f.mu.Unlock()

		if r.Method == http.MethodHead &&
			r.URL.Path != bucketPath &&
			r.URL.Path != bucketPath+"/" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(f.Close)

	return f
}

// Received returns a snapshot of the requests handled so far, in order.
func (f *FakeS3) Received() []*http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]*http.Request(nil), f.requests...)
}

// FirstRequest returns the first request or fails the test if none arrived.
func (f *FakeS3) FirstRequest(t *testing.T) *http.Request {
	t.Helper()

	requests := f.Received()
	require.NotEmpty(t, requests, "expected the driver to send a request to the fake S3 server")

	return requests[0]
}
