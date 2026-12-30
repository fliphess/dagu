// Copyright The Dagu Authors
// SPDX-License-Identifier: GPL-3.0-or-later

package coordinator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dagucloud/dagu/v3/internal/dispatch"
	"github.com/dagucloud/dagu/v3/internal/ir"
	"github.com/dagucloud/dagu/v3/internal/proto/convert"
	coordinatorv1 "github.com/dagucloud/dagu/v3/proto/coordinator/v1"
)

// cancel asks, as the caller of ctx, to cancel the run that req names, and
// returns the code of the answer.
func (f *identityFixture) cancel(t *testing.T, ctx context.Context, req *coordinatorv1.RequestCancelRequest) codes.Code {
	t.Helper()
	resp, err := f.h.RequestCancel(ctx, req)
	if err != nil {
		return status.Code(err)
	}
	require.True(t, resp.GetAccepted(), resp.GetError())
	return codes.OK
}

func cancelNightly() *coordinatorv1.RequestCancelRequest {
	return &coordinatorv1.RequestCancelRequest{DagName: "nightly", DagRunId: "run-1"}
}

// cancelRestore asks to cancel the child run child-1 of the run run-1, for
// the attempt parent names, or for none.
func cancelRestore(parent *coordinatorv1.CallerAttempt) *coordinatorv1.RequestCancelRequest {
	return &coordinatorv1.RequestCancelRequest{
		DagName: "restore", DagRunId: "child-1", RootDagRunName: "nightly", RootDagRunId: "run-1", Caller: parent,
	}
}

// caller is the attempt a of the run that identityWorker runs, as its calls
// name it.
func (a *identityAttempt) caller() *coordinatorv1.CallerAttempt {
	return &coordinatorv1.CallerAttempt{
		WorkerId: identityWorker, AttemptKey: a.task.AttemptKey, AttemptId: a.task.AttemptId, ClaimToken: a.task.ClaimToken,
	}
}

// A worker cancels a child run of the run it runs, also one the server
// dispatched, for a call that names the run's attempt. Another worker may
// not, and neither may the worker without the attempt (Spec 108).
func TestCancelChildOfWorkerRun(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	parent := f.start(t, f.nightlyTask())
	require.NoError(t, f.dispatch(t, f.ctx, restoreTask()))

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.certificateContext("cert-2"), cancelRestore(parent.caller())))
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelRestore(nil)))
	assert.Equal(t, codes.OK, f.cancel(t, f.worker, cancelRestore(parent.caller())))
}

// An attempt of one run cancels no child run of another run of the worker.
func TestCancelChildOfOtherRun(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	f.start(t, f.nightlyTask())
	other := f.nightlyTask()
	other.DagRunId = "run-2"
	second := f.start(t, other)
	require.NoError(t, f.dispatch(t, f.ctx, restoreTask()))

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelRestore(second.caller())))
}

// A worker cancels a run it dispatched while the run waits for a worker,
// and once another worker runs it. Neither another worker nor the one that
// runs it may (Spec 108).
func TestCancelRunWorkerDispatched(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	dispatcher := f.worker
	require.NoError(t, f.dispatch(t, dispatcher, f.nightlyTask()))
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.certificateContext("cert-2"), cancelNightly()), "a queued run")

	f.worker = f.certificateContext("cert-2")
	f.claim(t)
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.certificateContext("cert-3"), cancelNightly()))
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelNightly()), "the worker that runs it")
	assert.Equal(t, codes.OK, f.cancel(t, dispatcher, cancelNightly()))
}

// A worker cancels a queued run it dispatched before any worker claims it.
func TestCancelQueuedRunWorkerDispatched(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	require.NoError(t, f.dispatch(t, f.worker, f.nightlyTask()))
	assert.Equal(t, codes.OK, f.cancel(t, f.worker, cancelNightly()))
}

// A worker cancels a run it dispatched or a child run of its run only in the
// namespace of the run.
func TestCancelInAnotherNamespace(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	parent := f.start(t, f.nightlyTask())
	require.NoError(t, f.dispatch(t, f.worker, restoreTask()))
	f.h.namespaces = sameStores{&f.h.defaults}
	other := convert.NamespaceScopeToProto(dispatch.NamespaceScope{ID: "namespace-2"})

	req := cancelRestore(parent.caller())
	req.Namespace = other
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, req), "the child run of its run")
	req.Caller = nil
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, req), "a run it dispatched")
}

// A worker with a certificate hears the same refusal for a run that does not
// exist as for one it may not cancel.
func TestCancelUnknownRun(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	unknown := &coordinatorv1.RequestCancelRequest{DagName: "nightly", DagRunId: "run-9"}

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, unknown))
	resp, err := f.h.RequestCancel(f.ctx, unknown)
	require.NoError(t, err)
	assert.False(t, resp.GetAccepted(), "the peer token hears that the run is not found")
}

// A worker with a certificate may cancel no run the server started, also not
// the one it runs, while a call on the peer token may cancel any run.
func TestCancelOtherRunRefused(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	f.start(t, f.nightlyTask())

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelNightly()), "the run it runs")
	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.certificateContext("cert-2"), cancelNightly()))
	assert.Equal(t, codes.OK, f.cancel(t, f.ctx, cancelNightly()))
}

// The child run of a run that a worker ran stays the worker's to cancel only
// while the worker holds the parent's lease.
func TestCancelChildAfterParentEnded(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	parent := f.start(t, f.nightlyTask())
	require.NoError(t, f.dispatch(t, f.ctx, restoreTask()))
	require.NoError(t, f.h.dagRunLeaseStore.Delete(f.ctx, leaseKeyOf(t, f, "run-1")))

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelRestore(parent.caller())))
}

// The child run of a run stays the worker's to cancel only while the lease
// of the run is fresh.
func TestCancelChildOfStaleRun(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture(t).withCertificate(t)
	parent := f.start(t, f.nightlyTask())
	require.NoError(t, f.dispatch(t, f.ctx, restoreTask()))
	key := leaseKeyOf(t, f, "run-1")
	lease, err := f.h.dagRunLeaseStore.Get(f.ctx, key)
	require.NoError(t, err)
	require.NoError(t, f.h.dagRunLeaseStore.Delete(f.ctx, key))
	lease.LastHeartbeatAt = time.Now().Add(-time.Hour).UnixMilli()
	require.NoError(t, f.h.dagRunLeaseStore.Upsert(f.ctx, *lease))

	assert.Equal(t, codes.PermissionDenied, f.cancel(t, f.worker, cancelRestore(parent.caller())))
}

// leaseKeyOf returns the key of the lease of the latest attempt of the root
// run runID of the DAG nightly.
func leaseKeyOf(t *testing.T, f *identityFixture, runID string) string {
	t.Helper()
	attempt, err := f.runs.FindAttempt(f.ctx, ir.DAGRunRef{Name: "nightly", ID: runID})
	require.NoError(t, err)
	run, err := attempt.ReadStatus(f.ctx)
	require.NoError(t, err)
	return run.EffectiveClaimKey()
}
