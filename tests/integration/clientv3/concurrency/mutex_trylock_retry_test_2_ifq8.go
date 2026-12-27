// Copyright 2026 The etcd Authors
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

package concurrency_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/tests/v3/framework/integration"
)

// TestMutexTryLockRetryRemovesStaleKey loses the reply to an acquire that
// created the key and fails every delete during the same outage. Once the
// outage ends, a contended retry must not leave the first key in the queue.
func TestMutexTryLockRetryRemovesStaleKey(t *testing.T) {
	prefix := "/" + t.Name()
	var outage atomic.Bool
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		if !outage.Load() {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		if txn, ok := req.(*etcdserverpb.TxnRequest); ok {
			for _, op := range txn.Success {
				if op.GetRequestPut() == nil {
					continue
				}
				if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
					return err
				}
				return status.Error(codes.DeadlineExceeded, "lost acquire response")
			}
		}
		return status.Error(codes.Unavailable, "simulated outage")
	}
	cli, err := integration.NewClient(t, clientv3.Config{
		Endpoints:       exampleEndpoints(),
		MaxUnaryRetries: 1,
		DialOptions:     []grpc.DialOption{grpc.WithChainUnaryInterceptor(interceptor)},
	})
	require.NoError(t, err)
	defer cli.Close()
	ownerSession, err := concurrency.NewSession(cli)
	require.NoError(t, err)
	defer ownerSession.Close()
	retrySession, err := concurrency.NewSession(cli)
	require.NoError(t, err)
	defer retrySession.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := concurrency.NewMutex(ownerSession, prefix)
	require.NoError(t, owner.Lock(ctx))

	retry := concurrency.NewMutex(retrySession, prefix)
	outage.Store(true)
	err = retry.TryLock(ctx)
	outage.Store(false)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	staleKey := retry.Key()
	resp, err := cli.Get(ctx, staleKey)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "the lost acquire should have created the key")

	require.ErrorIs(t, retry.TryLock(ctx), concurrency.ErrLocked)
	resp, err = cli.Get(ctx, staleKey)
	require.NoError(t, err)
	require.Empty(t, resp.Kvs, "the retry left the first attempt's key behind")

	require.NoError(t, owner.Unlock(ctx))
	next := concurrency.NewMutex(ownerSession, prefix)
	require.NoError(t, next.TryLock(ctx))
	require.NoError(t, next.Unlock(ctx))
}
