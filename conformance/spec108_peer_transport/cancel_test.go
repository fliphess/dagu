// Copyright The Dagu Authors
// SPDX-License-Identifier: GPL-3.0-or-later

package spec108_peer_transport_test

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/dagucloud/dagu/v3/conformance/harness"
	coordinatorv1 "github.com/dagucloud/dagu/v3/proto/coordinator/v1"
)

// A worker with a certificate cancels a child run of the run it holds, for a
// call that names the run's attempt, and a run it dispatched. It cancels no
// other run, also not the one it holds (Spec 108 §Cancelling a run).
func TestCancelByWorker(t *testing.T) {
	t.Parallel()
	dagu := harness.NewRunner(t)
	peer := newPeerFixture(t, dagu)
	services := startStartAll(t, dagu, append(peer.env, "DAGU_AUTH_MODE=none")...)
	defer services.process.Stop()

	code, body := services.call(t, http.MethodPost, "/api/v1/workers/invites", `{"reusable": true}`)
	require.Equal(t, http.StatusCreated, code, body)
	var created struct {
		Invite string `json:"invite"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &created))
	holder, _ := peer.enrollWorker(t, services.coordinator, created.Invite, "holder")
	other, _ := peer.enrollWorker(t, services.coordinator, created.Invite, "other")
	parent := services.claimRun(t, dagu, holder, "holder")

	// The server dispatches a child run of the held run, and the other worker
	// a run of its own. No worker takes either.
	const waiting = "worker_selector:\n  holder: nobody\nsteps:\n  - run: sleep 60\n"
	server := coordinatorv1.NewCoordinatorServiceClient(dialCoordinator(t, services.coordinator, peer.builtinTLS()))
	token := metadata.AppendToOutgoingContext(callContext(t), "dagu-peer-token", peer.token)
	_, err := server.Dispatch(token, &coordinatorv1.DispatchRequest{Task: &coordinatorv1.Task{
		Operation: coordinatorv1.Operation_OPERATION_START, DagRunId: "child-1", Target: "child", Definition: waiting,
		RootDagRunName: "held_holder", RootDagRunId: parent.DagRunId, ParentDagRunName: "held_holder", ParentDagRunId: parent.DagRunId,
		WorkerSelector: map[string]string{"holder": "nobody"},
	}}, grpc.WaitForReady(true))
	require.NoError(t, err)
	_, err = other.Dispatch(callContext(t), &coordinatorv1.DispatchRequest{Task: &coordinatorv1.Task{
		Operation: coordinatorv1.Operation_OPERATION_START, DagRunId: "own-1", Target: "own", Definition: waiting,
		WorkerSelector: map[string]string{"holder": "nobody"},
	}})
	require.NoError(t, err)

	caller := &coordinatorv1.CallerAttempt{WorkerId: "holder", AttemptKey: parent.AttemptKey, AttemptId: parent.AttemptId}
	child := func(caller *coordinatorv1.CallerAttempt) *coordinatorv1.RequestCancelRequest {
		return &coordinatorv1.RequestCancelRequest{
			DagName: "child", DagRunId: "child-1", RootDagRunName: "held_holder", RootDagRunId: parent.DagRunId, Caller: caller,
		}
	}
	cancel := func(worker coordinatorv1.CoordinatorServiceClient, req *coordinatorv1.RequestCancelRequest) codes.Code {
		t.Helper()
		resp, err := worker.RequestCancel(callContext(t), req)
		if err != nil {
			return status.Code(err)
		}
		require.True(t, resp.GetAccepted(), resp.GetError())
		return codes.OK
	}
	held := &coordinatorv1.RequestCancelRequest{DagName: "held_holder", DagRunId: parent.DagRunId}
	own := &coordinatorv1.RequestCancelRequest{DagName: "own", DagRunId: "own-1"}

	assert.Equal(t, codes.PermissionDenied, cancel(holder, held), "the run it holds")
	assert.Equal(t, codes.PermissionDenied, cancel(holder, own), "a run another worker dispatched")
	assert.Equal(t, codes.PermissionDenied, cancel(other, child(caller)), "a child run of another worker's run")
	assert.Equal(t, codes.PermissionDenied, cancel(holder, child(nil)), "a child run, naming no attempt")
	assert.Equal(t, codes.OK, cancel(holder, child(caller)))
	assert.Equal(t, codes.OK, cancel(other, own))
}
