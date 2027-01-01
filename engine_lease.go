package noderunner

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// Lease represents a workflow execution lease held by a runner — the
// type itself is aliased to nodestore.WorkflowLease in
// durable_aliases.go under the storage-ownership move.
// A workflow may run on at most one runner at a time; the lease is
// renewed by heartbeat and can be taken over once it expires.

// Runner describes an engine process registered in the shared store —
// aliased to nodestore.Runner in durable_aliases.go.

// LeaseStore is the persistence contract the engine uses for
// multi-runner lease coordination. It lives in flowrunner (not
// flowadmin/storage) because the import direction is
// flowadmin/storage -> flowrunner. Implementations must compare
// expiry against the database clock (CURRENT_TIMESTAMP), not the
// caller's clock, so hosts with skewed clocks still agree.
type LeaseStore interface {
	// ClaimLease attempts to acquire (or re-acquire) the lease for
	// workflowID on behalf of runnerID. held=false means another live
	// runner owns it; holder then carries that runner's ID.
	ClaimLease(workflowID, runnerID string, ttl time.Duration) (held bool, holder string, err error)
	// RenewLease extends the lease expiry. ok=false means the lease
	// was lost (expired and claimed by another runner, or released).
	RenewLease(workflowID, runnerID string, ttl time.Duration) (ok bool, err error)
	// ReleaseLease drops the lease if (and only if) runnerID owns it.
	ReleaseLease(workflowID, runnerID string) error
	// ListLeases returns all workflow leases (expired ones included).
	ListLeases() ([]Lease, error)
	// UpsertRunner registers/refreshes a runner heartbeat row.
	UpsertRunner(r Runner) error
	// ListRunners returns all known runners.
	ListRunners() ([]Runner, error)
}

// ErrWorkflowLeaseHeld marks a deployment rejected because another
// live runner owns the workflow lease. It is wrapped in the returned
// error so resume reconciliation can distinguish contention from a
// permanent activation failure.
var ErrWorkflowLeaseHeld = errors.New("workflow lease held by another runner")

// Default lease timing: heartbeat every 5s, leases live for 15s —
// a dead runner's leases are claimable after ~3 missed heartbeats.
const (
	DefaultLeaseTTL               = 15 * time.Second
	DefaultLeaseHeartbeatInterval = 5 * time.Second
)

// runnerID returns the configured RunnerID, defaulting to the OS
// hostname (pod name under K8s, hostname elsewhere).
func (e *WorkflowEngine) runnerID() string {
	if e.RunnerID != "" {
		return e.RunnerID
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "runner-unknown"
	}
	return host
}

// leaseTTL returns the configured lease TTL or the default.
func (e *WorkflowEngine) leaseTTL() time.Duration {
	if e.LeaseTTL > 0 {
		return e.LeaseTTL
	}
	return DefaultLeaseTTL
}

// heartbeatInterval returns the configured heartbeat tick or default.
func (e *WorkflowEngine) heartbeatInterval() time.Duration {
	if e.LeaseHeartbeatInterval > 0 {
		return e.LeaseHeartbeatInterval
	}
	return DefaultLeaseHeartbeatInterval
}

// claimLease acquires the workflow lease before execution. It is a
// no-op when no LeaseStore is configured (single-runner installs keep
// working unchanged).
func (e *WorkflowEngine) claimLease(workflowID string) error {
	if e.LeaseStore == nil {
		return nil
	}
	held, holder, err := e.LeaseStore.ClaimLease(workflowID, e.runnerID(), e.leaseTTL())
	if err != nil {
		return fmt.Errorf("%w: %v", errWorkflowLeaseClaim, err)
	}
	if !held {
		return fmt.Errorf("workflow is leased to runner %s: %w", holder, ErrWorkflowLeaseHeld)
	}
	return nil
}

type leaseRenewalValidityStore interface {
	RenewLeaseWithValidity(workflowID, runnerID string, ttl time.Duration) (bool, time.Duration, error)
}

// renewLeaseForActivation verifies ownership immediately before a recovered
// workflow is registered. Lease stores that expose the post-write validity
// bound must leave enough time for the first heartbeat. For older/custom
// stores, the synchronous renewal duration is a conservative bound: if the
// call returns quickly enough, the new expiry cannot already be inside the
// first heartbeat window.
func (e *WorkflowEngine) renewLeaseForActivation(workflowID string) (bool, error) {
	ttl := e.leaseTTL()
	if store, ok := e.LeaseStore.(leaseRenewalValidityStore); ok {
		owned, validFor, err := store.RenewLeaseWithValidity(workflowID, e.runnerID(), ttl)
		if err != nil || !owned {
			return owned, err
		}
		return validFor > e.heartbeatInterval(), nil
	}

	started := time.Now()
	owned, err := e.LeaseStore.RenewLease(workflowID, e.runnerID(), ttl)
	if err != nil || !owned {
		return owned, err
	}
	return time.Since(started)+e.heartbeatInterval() < ttl, nil
}

// releaseLease drops the workflow lease if this runner owns it.
func (e *WorkflowEngine) releaseLease(workflowID string) {
	if e.LeaseStore == nil {
		return
	}
	_ = e.LeaseStore.ReleaseLease(workflowID, e.runnerID())
}

// startLeaseTeardownRenewal keeps the outgoing lease valid while slow
// listener teardown runs. The caller already holds the workflow lifecycle
// lock, so these renewals cannot race another local claim; they only stop
// a replacement runner from treating the lease as expired while sockets
// are still draining. The returned function waits for any in-flight renew
// before returning so a final release cannot be followed by a stray renewal.
func (e *WorkflowEngine) startLeaseTeardownRenewal(workflowID string) func() {
	if e.LeaseStore == nil {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		interval := e.heartbeatInterval()
		if halfTTL := e.leaseTTL() / 2; interval > halfTTL {
			interval = halfTTL
		}
		if interval <= 0 {
			interval = time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		renew := func() {
			_, _ = e.LeaseStore.RenewLease(workflowID, e.runnerID(), e.leaseTTL())
		}
		renew()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				renew()
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
	}
}

// LeaseRunner returns the runner ID currently holding the workflow's
// lease, or "" when unleased / leases are not configured. Used by the
// API to surface runner_id on workflow-status.
func (e *WorkflowEngine) LeaseRunner(workflowID string) string {
	if e.LeaseStore == nil {
		return ""
	}
	leases, err := e.LeaseStore.ListLeases()
	if err != nil {
		return ""
	}
	for _, l := range leases {
		if l.WorkflowID == workflowID {
			return l.RunnerID
		}
	}
	return ""
}

// startLeaseHeartbeat launches the heartbeat goroutine on first use.
// Each tick renews this runner's leases, upserts its runners row and
// runs the janitor pass (stop local workflows whose lease was lost).
//
// DEFERRED (see task 35 / spike): autostart — workflows marked running
// in the DB whose lease has expired should be claimed and started here.
// The engine has no access to stored workflow definitions (storage
// imports flowrunner, not vice versa), so loading the definition is a
// storage-layer concern; wire it once a definition-provider callback
// is added to the engine.
func (e *WorkflowEngine) startLeaseHeartbeat() {
	e.leaseOnce.Do(func() {
		go e.leaseHeartbeat()
	})
}

// leaseHeartbeat is the periodic renew/janitor loop.
func (e *WorkflowEngine) leaseHeartbeat() {
	ticker := time.NewTicker(e.heartbeatInterval())
	defer ticker.Stop()
	for range ticker.C {
		e.heartbeatTick()
	}
}

// consumeLeaseRecheck atomically consumes a skipped-renewal mark.
func (e *WorkflowEngine) consumeLeaseRecheck(workflowID string) bool {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	recheck := e.leaseRechecks[workflowID]
	delete(e.leaseRechecks, workflowID)
	return recheck
}

// clearLeaseRecheck drops a skipped-renewal mark after a successful claim;
// the claim itself has already refreshed ownership.
func (e *WorkflowEngine) clearLeaseRecheck(workflowID string) {
	e.runMu.Lock()
	delete(e.leaseRechecks, workflowID)
	e.runMu.Unlock()
}

// recheckWorkflowLease renews one workflow outside the shared heartbeat
// loop. It is used when a contended deployment caused the periodic pass to
// skip that workflow and the deployment subsequently failed to claim the
// lease, so the still-current run must not wait for the next tick.
func (e *WorkflowEngine) recheckWorkflowLease(workflowID string) {
	if e.LeaseStore == nil {
		return
	}
	runnerID := e.runnerID()
	lifecycleMu := e.lifecycleLock(workflowID)
	lifecycleMu.Lock()
	e.runMu.Lock()
	_, running := e.running[workflowID]
	generation := e.runGen[workflowID]
	e.runMu.Unlock()
	if !running {
		lifecycleMu.Unlock()
		return
	}
	ok, err := e.LeaseStore.RenewLease(workflowID, runnerID, e.leaseTTL())
	lifecycleMu.Unlock()
	if err != nil {
		e.EmitEvent(workflowID, "", "", "warn", fmt.Sprintf("lease renewal failed: %v", err))
		return
	}
	if !ok {
		e.EmitEvent(workflowID, "", "", "warn", "workflow lease lost — stopping local execution")
		_, _ = e.stopWorkflow(workflowID, generation, true, false)
	}
}

// heartbeatTick performs one renew + janitor + runner-upsert pass.
func (e *WorkflowEngine) heartbeatTick() {
	if e.LeaseStore == nil {
		return
	}
	runnerID := e.runnerID()

	e.runMu.Lock()
	ids := make([]string, 0, len(e.running))
	for id := range e.running {
		ids = append(ids, id)
	}
	e.runMu.Unlock()

	lost := 0
	for _, id := range ids {
		// Renew while holding the same lifecycle lock as lease claim +
		// registration. The generation and ownership observed by the renewal
		// therefore belong to one run even when another workflow operation is
		// slow. Release the lock before stopping so StopWorkflow keeps its
		// pause-lock -> lifecycle-lock ordering.
		lifecycleMu := e.lifecycleLock(id)
		// A contended lifecycle lock means a deployment is already performing
		// this workflow's lease claim/registration. Revisit it on the next tick
		// rather than letting one slow claim delay renewal of unrelated leases.
		if !lifecycleMu.TryLock() {
			e.runMu.Lock()
			e.leaseRechecks[id] = true
			e.runMu.Unlock()
			continue
		}
		e.runMu.Lock()
		_, running := e.running[id]
		generation := e.runGen[id]
		e.runMu.Unlock()
		if !running {
			lifecycleMu.Unlock()
			continue
		}
		ok, err := e.LeaseStore.RenewLease(id, runnerID, e.leaseTTL())
		lifecycleMu.Unlock()
		if err != nil {
			e.EmitEvent(id, "", "", "warn", fmt.Sprintf("lease renewal failed: %v", err))
			continue
		}
		if !ok {
			// Janitor: the lease was taken over (or lost) — stop the
			// local copy so two runners never execute the same flow. The
			// renewal result belongs to the snapshotted generation; if a
			// redeploy registered while this stop was waiting, its fresh
			// lease must not be released as collateral damage.
			e.EmitEvent(id, "", "", "warn", "workflow lease lost — stopping local execution")
			stopped, _ := e.stopWorkflow(id, generation, true, false)
			if stopped {
				lost++
			}
		}
	}

	host, _ := os.Hostname()
	if err := e.LeaseStore.UpsertRunner(Runner{
		RunnerID:     runnerID,
		Hostname:     host,
		Version:      e.RunnerVersion,
		LastSeen:     time.Now().UTC(),
		RunningCount: len(ids) - lost,
	}); err != nil {
		// Runner table is advisory — never kill the heartbeat over it.
		e.EmitEvent("", "", "", "debug", fmt.Sprintf("runner heartbeat upsert failed: %v", err))
	}
}
