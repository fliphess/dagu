// Copyright The Dagu Authors
// SPDX-License-Identifier: GPL-3.0-or-later

package coordinator

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dagucloud/dagu/v3/internal/dagrun"
	"github.com/dagucloud/dagu/v3/internal/dispatch"
	"github.com/dagucloud/dagu/v3/internal/ir"
	coordinatorv1 "github.com/dagucloud/dagu/v3/proto/coordinator/v1"
)

const cancelDenied = "cancel of the DAG run denied"

// authorizeCancel reports why the caller may not cancel the run of attempt.
// A call on the peer token may cancel any run. A call with a worker
// certificate may cancel a child run of the attempt that req names, when the
// worker holds that attempt, and a run that the certificate dispatched, as an
// interrupted dagu start on a worker does (Spec 108).
func (h *Handler) authorizeCancel(ctx context.Context, req *coordinatorv1.RequestCancelRequest, attempt dagrun.Attempt) error {
	if h.callerCertificate(ctx) == nil {
		return nil
	}
	run, err := attempt.ReadStatusUncached(ctx)
	if err != nil {
		return status.Error(codes.Unavailable, "the status of the DAG run cannot be read now: "+err.Error())
	}
	if run == nil {
		return status.Error(codes.PermissionDenied, cancelDenied)
	}
	if caller := req.GetCaller(); caller != nil {
		child, err := h.childOfCaller(ctx, caller, run)
		if err != nil || child {
			return err
		}
	}
	dispatched, err := h.dispatchedByCaller(ctx, attempt, run)
	if err != nil {
		return status.Error(codes.Unavailable, "the records of the DAG run cannot be read now: "+err.Error())
	}
	if !dispatched {
		return status.Error(codes.PermissionDenied, cancelDenied)
	}
	return nil
}

// childOfCaller reports whether run is a child run of the attempt that caller
// names and the worker of the call holds. A caller that does not hold the
// attempt is no parent of run, which may still be one it dispatched.
func (h *Handler) childOfCaller(ctx context.Context, caller *coordinatorv1.CallerAttempt, run *ir.DAGRunStatus) (bool, error) {
	lease, err := h.dispatchLease(ctx, relayIdentity{
		workerID: caller.GetWorkerId(), attemptKey: caller.GetAttemptKey(), attemptID: caller.GetAttemptId(), claimToken: caller.GetClaimToken(),
	}, cancelDenied)
	if status.Code(err) == codes.PermissionDenied {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return lease.Namespace == scopeOf(ctx) && run.Root == leaseRoot(lease) && run.Parent == lease.DAGRun, nil
}

// dispatchedByCaller reports whether the worker certificate of the call
// dispatched the run of attempt: whether the starter on the attempt's lease,
// or on its task while no worker has accepted it, names that certificate.
func (h *Handler) dispatchedByCaller(ctx context.Context, attempt dagrun.Attempt, run *ir.DAGRunStatus) (bool, error) {
	id := h.callerCertificateID(ctx)
	if h.dagRunLeaseStore != nil {
		if key := run.EffectiveClaimKey(); key != "" {
			lease, err := h.dagRunLeaseStore.Get(ctx, key)
			switch {
			case err == nil:
				return lease.AttemptID == attempt.ID() && lease.Namespace == scopeOf(ctx) && dispatchedBy(lease.Starter, id), nil
			case !errors.Is(err, dispatch.ErrDAGRunLeaseNotFound):
				return false, err
			}
		}
	}
	if h.dispatchTaskStore == nil {
		return false, nil
	}
	attemptKey := dispatch.AttemptKeyForStatus(run, attempt.ID())
	if attemptKey == "" {
		return false, nil
	}
	task, err := h.dispatchTaskStore.AttemptTask(ctx, attemptKey)
	if err != nil || task == nil {
		return false, err
	}
	return task.Namespace == scopeOf(ctx) && dispatchedBy(task.Starter, id), nil
}

// dispatchedBy reports whether starter names the worker certificate id as the
// one that dispatched its run.
func dispatchedBy(starter *dispatch.RunStarter, id string) bool {
	return starter != nil && id != "" && starter.DispatchedBy == id
}
