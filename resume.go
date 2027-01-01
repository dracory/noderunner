package noderunner

import (
	"context"
	"errors"
	"fmt"
	"time"

	nodestore "github.com/dracory/nodestore"
)

var (
	errWorkflowNoLongerDeployed     = errors.New("workflow is no longer deployed")
	errWorkflowAlreadyRunning       = errors.New("workflow is already running locally")
	errWorkflowDeploymentValidation = errors.New("workflow deployment validation failed")
	errWorkflowLeaseRenewal         = errors.New("workflow lease renewal failed")
	errWorkflowLeaseClaim           = errors.New("workflow lease claim failed")
)

// ResumeDeployed re-activates every workflow whose stored deployed
// flag is set — the boot-time continuation path (durability is a
// semantic, not a flag). Called in the background by the host on
// mount (e.g. nodeadmin), it returns one error per workflow that
// failed to redeploy; an empty result means a clean resume.
//
// A crash mid-traversal is a full redeploy of that workflow — the
// engine restarts it from activation. Durable inbox rows left
// undelivered are drained by the deploy path itself (requeueDurable
// runs at the tail of executeWorkflow), so persisted-but-undelivered
// messages resume processing after restart. Node-level durable state
// (queue-dir backends) reconciles when the store is opened.
func (e *WorkflowEngine) ResumeDeployed(ctx context.Context, store nodestore.StoreInterface) []error {
	workflows, err := store.WorkflowList(ctx, nodestore.WorkflowQuery().WithDeployed(true))
	if err != nil {
		return []error{fmt.Errorf("list deployed workflows: %w", err)}
	}
	var errs []error
	for _, wf := range workflows {
		if wf == nil || !wf.GetDeployed() {
			continue
		}
		if _, err := e.DeployWorkflow(ctx, wf, nodestore.NewMessage().SetTimestamp(time.Now())); err != nil {
			errs = append(errs, fmt.Errorf("resume workflow %q: %w", wf.GetID(), err))
			if errors.Is(err, ErrWorkflowLeaseHeld) {
				e.startLeaseContentionRetry(ctx, store, wf.GetID())
			}
		}
	}
	return errs
}

// deployWorkflowIfStoredDeployed deploys through the normal activation path,
// but re-reads the stored workflow after claiming the lease and before
// registering or activating the run. This closes the failover stop race: the
// row read before waiting on the lease may predate an operator stop.
func (e *WorkflowEngine) deployWorkflowIfStoredDeployed(ctx context.Context, store nodestore.StoreInterface, workflow nodestore.WorkflowInterface, input nodestore.MessageInterface) (string, error) {
	return e.deployWorkflowWithValidation(ctx, workflow, input, DeployFull, func(ctx context.Context, workflowID string) (bool, error) {
		current, err := store.WorkflowFindByID(ctx, workflowID)
		if err != nil {
			return false, err
		}
		return current != nil && current.GetDeployed(), nil
	})
}

// workflowRecoveryState reports whether a run is already registered locally
// or another deployment is between registration and activation. The deploy
// lock is held while inspecting registration so a paused operator deploy
// cannot be superseded by a stale boot-reconciliation retry merely because
// its public status is "paused" rather than "running".
func (e *WorkflowEngine) workflowRecoveryState(workflowID string) (registered bool, starting bool) {
	deployMu := e.deployLock(workflowID)
	if !deployMu.TryLock() {
		return false, true
	}
	defer deployMu.Unlock()

	lifecycleMu := e.lifecycleLock(workflowID)
	lifecycleMu.Lock()
	e.runMu.Lock()
	_, registered = e.running[workflowID]
	e.runMu.Unlock()
	lifecycleMu.Unlock()
	return registered, false
}

// startLeaseContentionRetry keeps one replacement-runner retry loop per
// workflow. A replacement runner can start while the previous runner still
// owns the lease; once that owner stops or its lease expires, the retry
// claims and activates the persisted deployed workflow instead of leaving
// it offline until another process restart.
func (e *WorkflowEngine) startLeaseContentionRetry(ctx context.Context, store nodestore.StoreInterface, workflowID string) {
	e.resumeRetriesMu.Lock()
	if e.resumeRetries == nil {
		e.resumeRetries = map[string]bool{}
	}
	if e.resumeRetries[workflowID] {
		e.resumeRetriesMu.Unlock()
		return
	}
	e.resumeRetries[workflowID] = true
	e.resumeRetriesMu.Unlock()

	go func() {
		defer func() {
			e.resumeRetriesMu.Lock()
			delete(e.resumeRetries, workflowID)
			e.resumeRetriesMu.Unlock()
		}()

		ticker := time.NewTicker(e.heartbeatInterval())
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			workflow, err := store.WorkflowFindByID(ctx, workflowID)
			if err != nil {
				continue
			}
			if workflow == nil || !workflow.GetDeployed() {
				return
			}
			registered, starting := e.workflowRecoveryState(workflowID)
			if registered {
				return
			}
			if starting {
				continue
			}
			if _, err := e.deployWorkflowIfStoredDeployed(ctx, store, workflow, nodestore.NewMessage().SetTimestamp(time.Now())); err == nil {
				return
			} else if errors.Is(err, errWorkflowDeploymentValidation) || errors.Is(err, errWorkflowLeaseRenewal) || errors.Is(err, errWorkflowLeaseClaim) {
				continue
			} else if !errors.Is(err, ErrWorkflowLeaseHeld) {
				return
			}
		}
	}()
}
