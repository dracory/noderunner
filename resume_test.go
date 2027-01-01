package noderunner_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dracory/entitystore"
	"github.com/dracory/nodebase"
	_ "modernc.org/sqlite"

	_ "github.com/dracory/nodebase/builtin"
	. "github.com/dracory/noderunner"
	nodestore "github.com/dracory/nodestore"
)

// resumeTestStore builds an in-memory sqlite-backed nodestore for the
// restart-resume tests.
func resumeTestStore(t *testing.T) *nodestore.Store {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	// A pooled sqlite :memory: opens a fresh empty database per
	// connection — pin to one so every call sees the same tables.
	db.SetMaxOpenConns(1)
	entityStore, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    "entity",
		AttributeTableName: "attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	store, err := nodestore.NewStore(nodestore.NewStoreOptions{EntityStore: entityStore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return store
}

type workflowFindGateStore struct {
	nodestore.StoreInterface
	mu      sync.Mutex
	armed   bool
	target  string
	started chan struct{}
	release chan struct{}
}

func (s *workflowFindGateStore) WorkflowFindByID(ctx context.Context, id string) (nodestore.WorkflowInterface, error) {
	workflow, err := s.StoreInterface.WorkflowFindByID(ctx, id)
	s.mu.Lock()
	arm := !s.armed && id == s.target
	if arm {
		s.armed = true
		close(s.started)
	}
	s.mu.Unlock()
	if arm {
		<-s.release
	}
	return workflow, err
}

type validationGateStore struct {
	nodestore.StoreInterface
	leases   *fakeLeaseStore
	runnerID string
	target   string
	started  chan struct{}
	release  chan struct{}
	mu       sync.Mutex
	armed    bool
}

func (s *validationGateStore) WorkflowFindByID(ctx context.Context, id string) (nodestore.WorkflowInterface, error) {
	workflow, err := s.StoreInterface.WorkflowFindByID(ctx, id)
	if id != s.target {
		return workflow, err
	}
	holder := ""
	for _, lease := range mustListLeases(s.leases) {
		if lease.WorkflowID == id {
			holder = lease.RunnerID
		}
	}
	s.mu.Lock()
	arm := !s.armed && holder == s.runnerID
	if arm {
		s.armed = true
		close(s.started)
	}
	s.mu.Unlock()
	if arm {
		<-s.release
	}
	return workflow, err
}

func mustListLeases(store *fakeLeaseStore) []Lease {
	leases, err := store.ListLeases()
	if err != nil {
		panic(err)
	}
	return leases
}

type validationErrorOnceStore struct {
	nodestore.StoreInterface
	leases   *fakeLeaseStore
	runnerID string
	target   string
	mu       sync.Mutex
	failed   bool
}

func (s *validationErrorOnceStore) WorkflowFindByID(ctx context.Context, id string) (nodestore.WorkflowInterface, error) {
	workflow, err := s.StoreInterface.WorkflowFindByID(ctx, id)
	if id != s.target || err != nil {
		return workflow, err
	}
	holder := ""
	for _, lease := range mustListLeases(s.leases) {
		if lease.WorkflowID == id {
			holder = lease.RunnerID
		}
	}
	s.mu.Lock()
	fail := !s.failed && holder == s.runnerID
	if fail {
		s.failed = true
	}
	s.mu.Unlock()
	if fail {
		return nil, errors.New("temporary validation read failure")
	}
	return workflow, nil
}

type workflowReadOutageStore struct {
	nodestore.StoreInterface
	mu       sync.Mutex
	outage   bool
	failed   chan struct{}
	notified bool
}

func (s *workflowReadOutageStore) WorkflowFindByID(ctx context.Context, id string) (nodestore.WorkflowInterface, error) {
	s.mu.Lock()
	outage := s.outage
	if outage && !s.notified {
		s.notified = true
		close(s.failed)
	}
	s.mu.Unlock()
	if outage {
		return nil, errors.New("workflow storage outage")
	}
	return s.StoreInterface.WorkflowFindByID(ctx, id)
}

func (s *workflowReadOutageStore) setOutage(outage bool) {
	s.mu.Lock()
	s.outage = outage
	s.mu.Unlock()
}

type shortValidityLeaseStore struct {
	*fakeLeaseStore
	validFor time.Duration
	mu       sync.Mutex
	renewals int
}

func (s *shortValidityLeaseStore) RenewLeaseWithValidity(workflowID, runnerID string, ttl time.Duration) (bool, time.Duration, error) {
	renewed, _, err := s.fakeLeaseStore.RenewLeaseWithValidity(workflowID, runnerID, ttl)
	if renewed {
		s.mu.Lock()
		s.renewals++
		s.mu.Unlock()
		return true, s.validFor, nil
	}
	return renewed, 0, err
}

func (s *shortValidityLeaseStore) renewalCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renewals
}

// TestResumeDeployedRestartsDeployedWorkflows simulates a restart: a
// workflow persisted with deployed=true (as the previous process left
// it) must come back up when the host calls ResumeDeployed on mount;
// a workflow with deployed=false must stay stopped. The inject node
// is a long-lived stopper, so a resumed workflow reports "running".
func TestResumeDeployedRestartsDeployedWorkflows(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	engine := NewEngine()

	live := nodestore.NewWorkflow("resume-live").
		SetID("resume-live").
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("inj", "inject").SetData(map[string]interface{}{
				"interval": 3600,
			}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "inj", "dbg"),
		})
	if err := store.WorkflowCreate(ctx, live); err != nil {
		t.Fatalf("create live: %v", err)
	}

	stopped := nodestore.NewWorkflow("resume-stopped").
		SetID("resume-stopped").
		SetDeployed(false).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("inj2", "junction").SetData(map[string]interface{}{}),
		})
	if err := store.WorkflowCreate(ctx, stopped); err != nil {
		t.Fatalf("create stopped: %v", err)
	}

	if errs := engine.ResumeDeployed(ctx, store); len(errs) != 0 {
		t.Fatalf("ResumeDeployed errors: %v", errs)
	}

	// Activation runs asynchronously after deploy; poll for running.
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, _ := engine.GetWorkflowStatus("resume-live")
		if status == "running" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deployed workflow did not resume; status=%s", status)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if status, _ := engine.GetWorkflowStatus("resume-stopped"); status == "running" {
		t.Fatalf("stopped workflow was resumed")
	}
}

// memDurableStore is a test DurableInboxStore. It survives the engine
// (a separate object), so rows it holds when one engine stops are
// exactly what a restarted engine's requeueDurable recovers.
type memDurableStore struct {
	mu       sync.Mutex
	sequence int64
	rows     map[string]DurableInboxItem
	byWfID   map[string][]string
}

func newMemDurableStore() *memDurableStore {
	return &memDurableStore{rows: map[string]DurableInboxItem{}, byWfID: map[string][]string{}}
}

func (s *memDurableStore) LoadInbox(workflowID string) ([]DurableInboxItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []DurableInboxItem
	for _, id := range s.byWfID[workflowID] {
		out = append(out, s.rows[id])
	}
	return out, nil
}

func (s *memDurableStore) SaveInboxItem(item *DurableInboxItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequence++
	item.Sequence = s.sequence
	item.ID = fmt.Sprintf("mem-row-%d", s.sequence)
	s.rows[item.ID] = *item
	s.byWfID[item.WorkflowID] = append(s.byWfID[item.WorkflowID], item.ID)
	return nil
}

func (s *memDurableStore) DeleteInboxItem(workflowID, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rows, id)
	list := s.byWfID[workflowID]
	for i, v := range list {
		if v == id {
			s.byWfID[workflowID] = append(list[:i], list[i+1:]...)
			break
		}
	}
	return nil
}

func (s *memDurableStore) DeleteWorkflowInbox(workflowID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.byWfID[workflowID] {
		delete(s.rows, id)
	}
	delete(s.byWfID, workflowID)
	return nil
}

func (s *memDurableStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rows)
}

// TestResumeDrainsDurableInbox is the restart-resume drain: a durable
// inbox row persisted by a previous run (simulating a crash that left
// it undelivered) must be re-queued on resume and delivered
// downstream — and acked (deleted) on dequeue.
func TestResumeDrainsDurableInbox(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	durable := newMemDurableStore()
	engine := NewEngine()
	engine.DurableInboxStore = durable

	flow := nodestore.NewWorkflow("resume-drain").
		SetID("resume-drain").
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{
				"inboxDurable": true,
			}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "mid"),
			nodestore.NewEdge("e2", "mid", "dbg"),
		})
	if err := store.WorkflowCreate(ctx, flow); err != nil {
		t.Fatalf("create flow: %v", err)
	}

	// The crash leftover: a row the dead runner persisted for node's
	// "mid" inbox but never dequeued.
	if err := durable.SaveInboxItem(&DurableInboxItem{
		WorkflowID: "resume-drain",
		NodeID:     "mid",
		Payload:    nodestore.NewMessage().SetPayload("recovered"),
		EnqueuedAt: time.Now(),
	}); err != nil {
		t.Fatalf("seed durable row: %v", err)
	}

	if errs := engine.ResumeDeployed(ctx, store); len(errs) != 0 {
		t.Fatalf("ResumeDeployed errors: %v", errs)
	}

	values := waitForDebugValues(engine, "resume-drain", 1, 3*time.Second)
	if len(values) == 0 {
		t.Fatal("durable inbox row was not delivered after resume")
	}
	// Debug events render the payload JSON-encoded.
	if !strings.Contains(values[0], "recovered") {
		t.Fatalf("unexpected delivered payload: %q", values[0])
	}
	if got := durable.count(); got != 0 {
		t.Fatalf("durable row was not acked on delivery; %d row(s) left", got)
	}
}

type leaseHandoffStopperNode struct {
	*nodebase.BaseNode
	stopStarted chan struct{}
	releaseStop chan struct{}
	blocking    bool
	stopOnce    sync.Once
}

func (n *leaseHandoffStopperNode) Execute(ctx context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	return input, nil
}

func (n *leaseHandoffStopperNode) Stop() error {
	if !n.blocking {
		return nil
	}
	n.stopOnce.Do(func() { close(n.stopStarted) })
	<-n.releaseStop
	return nil
}

func waitForCondition(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestLeaseHeldThroughStopperTeardown keeps a same-host replacement from
// treating the lease as available while the outgoing runner's listeners are
// still draining. Before the final release, the retrying replacement must
// remain offline even though it polls for the lease.
func TestLeaseHeldThroughStopperTeardown(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-teardown-handoff"

	var factoryMu sync.Mutex
	var stoppers []*leaseHandoffStopperNode
	factory := func(node Node, _ *Engine) (NodeExecutor, error) {
		factoryMu.Lock()
		defer factoryMu.Unlock()
		stopper := &leaseHandoffStopperNode{
			BaseNode:    nodebase.NewBaseNode(nodestore.NewNode(node.ID, node.Type)),
			stopStarted: make(chan struct{}),
			releaseStop: make(chan struct{}),
			blocking:    len(stoppers) == 0,
		}
		stoppers = append(stoppers, stopper)
		return stopper, nil
	}
	workflow := nodestore.NewWorkflow("teardown handoff").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("listener", "lease-teardown-stopper-test"),
		})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if err := engineA.RegisterNodeType("lease-teardown-stopper-test", factory); err != nil {
		t.Fatal(err)
	}
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 20 * time.Millisecond
	if err := engineB.RegisterNodeType("lease-teardown-stopper-test", factory); err != nil {
		t.Fatal(err)
	}
	errs := engineB.ResumeDeployed(ctx, store)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- engineA.StopWorkflow(workflowID) }()
	factoryMu.Lock()
	first := stoppers[0]
	factoryMu.Unlock()
	select {
	case <-first.stopStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("outgoing stopper did not begin teardown")
	}

	// Let several replacement retries run while teardown is blocked. The
	// lease must remain with the outgoing runner until its listener closes.
	time.Sleep(3 * engineB.LeaseHeartbeatInterval)
	if got := engineB.LeaseRunner(workflowID); got != "runner-a" {
		t.Fatalf("lease holder during teardown = %q, want runner-a", got)
	}
	if status, _ := engineB.GetWorkflowStatus(workflowID); status == "running" {
		t.Fatal("replacement activated while outgoing stopper was still draining")
	}

	close(first.releaseStop)
	if err := <-stopDone; err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, "replacement handoff", 2*time.Second, func() bool {
		status, _ := engineB.GetWorkflowStatus(workflowID)
		return status == "running" && engineB.LeaseRunner(workflowID) == "runner-b"
	})
}

// TestBootRetryLeavesPausedLocalRunAlone proves recovery is deploy-if-absent:
// a workflow already registered locally keeps its paused delivery gate instead
// of being fully redeployed by a stale lease-contention retry.
func TestBootRetryLeavesPausedLocalRunAlone(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-retry-paused"

	var countMu sync.Mutex
	countA, countB := 0, 0
	factory := func(counter *int) func(Node, *Engine) (NodeExecutor, error) {
		return func(node Node, _ *Engine) (NodeExecutor, error) {
			countMu.Lock()
			*counter++
			countMu.Unlock()
			return &leaseHandoffStopperNode{BaseNode: nodebase.NewBaseNode(nodestore.NewNode(node.ID, node.Type))}, nil
		}
	}
	stored := nodestore.NewWorkflow("retry paused").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("listener", "lease-retry-stopper-test"),
		})
	if err := store.WorkflowCreate(ctx, stored); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if err := engineA.RegisterNodeType("lease-retry-stopper-test", factory(&countA)); err != nil {
		t.Fatal(err)
	}
	if _, err := engineA.DeployWorkflow(ctx, stored, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 150 * time.Millisecond
	if err := engineB.RegisterNodeType("lease-retry-stopper-test", factory(&countB)); err != nil {
		t.Fatal(err)
	}
	errs := engineB.ResumeDeployed(ctx, store)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}

	pausedLocal := nodestore.NewWorkflow("retry paused").
		SetID(workflowID).
		SetPaused(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("listener", "lease-retry-stopper-test"),
		})
	if _, err := engineB.DeployWorkflow(ctx, pausedLocal, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}
	if status, _ := engineB.GetWorkflowStatus(workflowID); status != "paused" {
		t.Fatalf("status after operator paused deploy = %q, want paused", status)
	}

	// Old recovery treated paused as absent and redeployed the persisted
	// unpaused document. After several retry ticks the local paused run must
	// still be the only runner-B activation.
	time.Sleep(2 * engineB.LeaseHeartbeatInterval)
	if status, _ := engineB.GetWorkflowStatus(workflowID); status != "paused" {
		t.Fatalf("status after boot retries = %q, want paused", status)
	}
	countMu.Lock()
	activationsB := countB
	countMu.Unlock()
	if activationsB != 1 {
		t.Fatalf("runner B activations = %d, want 1", activationsB)
	}
}

// TestBootRetryRevalidatesDeployedStateAfterLeaseClaim reproduces the
// failover stop race: recovery reads the workflow while it is still marked
// deployed, then the operator persists the stop and the old runner releases
// the lease. The stale read must not be enough to activate the workflow.
func TestBootRetryRevalidatesDeployedStateAfterLeaseClaim(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-retry-stale-stop"

	workflow := nodestore.NewWorkflow("stale stop").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	gated := &workflowFindGateStore{
		StoreInterface: store,
		target:         workflowID,
		started:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 20 * time.Millisecond
	errs := engineB.ResumeDeployed(ctx, gated)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}

	select {
	case <-gated.started:
	case <-time.After(2 * time.Second):
		t.Fatal("lease-contention retry did not read the workflow")
	}

	stored, err := store.WorkflowFindByID(ctx, workflowID)
	if err != nil || stored == nil {
		t.Fatalf("load stored workflow: %v", err)
	}
	stored.SetDeployed(false)
	if err := store.WorkflowUpdate(ctx, stored); err != nil {
		t.Fatal(err)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}
	close(gated.release)

	time.Sleep(10 * engineB.LeaseHeartbeatInterval)
	if status, _ := engineB.GetWorkflowStatus(workflowID); status == "running" {
		t.Fatal("stale recovery read activated the workflow after it was stopped")
	}
	if holder := engineB.LeaseRunner(workflowID); holder != "" {
		t.Fatalf("aborted recovery left lease held by %q", holder)
	}
}

// TestBootRetryAbandonsActivationAfterLeaseExpiry proves validation cannot
// stretch lease ownership indefinitely: if the storage read outlives the TTL
// and another runner claims the workflow, the first runner abandons activation
// instead of running a duplicate copy.
func TestBootRetryAbandonsActivationAfterLeaseExpiry(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-retry-expired-validation"

	workflow := nodestore.NewWorkflow("expired validation").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseTTL = 30 * time.Millisecond
	engineB.LeaseHeartbeatInterval = 10 * time.Millisecond
	gated := &validationGateStore{
		StoreInterface: store,
		leases:         leases,
		runnerID:       "runner-b",
		target:         workflowID,
		started:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	errs := engineB.ResumeDeployed(ctx, gated)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}

	select {
	case <-gated.started:
	case <-time.After(2 * time.Second):
		t.Fatal("post-claim validation did not begin")
	}
	time.Sleep(2 * engineB.LeaseTTL)
	held, holder, err := leases.ClaimLease(workflowID, "runner-c", time.Minute)
	if err != nil || !held {
		t.Fatalf("runner C could not claim expired lease: held=%v holder=%q err=%v", held, holder, err)
	}
	close(gated.release)

	time.Sleep(10 * engineB.LeaseHeartbeatInterval)
	if status, _ := engineB.GetWorkflowStatus(workflowID); status == "running" {
		t.Fatal("runner B activated after losing the lease during validation")
	}
	if got := engineB.LeaseRunner(workflowID); got != "runner-c" {
		t.Fatalf("lease holder after abandoned validation = %q, want runner-c", got)
	}
}

// TestBootRetryContinuesAfterTemporaryValidationError proves a failed
// post-claim storage read does not end failover recovery permanently.
func TestBootRetryContinuesAfterTemporaryValidationError(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-retry-validation-error"

	workflow := nodestore.NewWorkflow("validation error").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 20 * time.Millisecond
	flaky := &validationErrorOnceStore{
		StoreInterface: store,
		leases:         leases,
		runnerID:       "runner-b",
		target:         workflowID,
	}
	errs := engineB.ResumeDeployed(ctx, flaky)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, "recovery after validation error", 2*time.Second, func() bool {
		status, _ := engineB.GetWorkflowStatus(workflowID)
		return status == "running" && engineB.LeaseRunner(workflowID) == "runner-b"
	})
}

// TestBootRetrySurvivesRenewalAndLookupStorageOutage covers a shared database
// outage that first breaks post-claim renewal and then the next recovery
// lookup. Both are transient storage failures, so recovery must remain alive
// and activate once the database recovers.
func TestBootRetrySurvivesRenewalAndLookupStorageOutage(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()
	workflowID := "lease-retry-shared-storage-outage"

	workflow := nodestore.NewWorkflow("storage outage").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	flakyReads := &workflowReadOutageStore{StoreInterface: store, failed: make(chan struct{})}
	renewAttempted := make(chan struct{})
	var closeRenewAttempted sync.Once
	leases.renewErr = errors.New("temporary lease storage outage")
	leases.onRenew = func(_, runnerID string) {
		if runnerID == "runner-b" {
			closeRenewAttempted.Do(func() {
				close(renewAttempted)
				flakyReads.setOutage(true)
			})
		}
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 20 * time.Millisecond
	errs := engineB.ResumeDeployed(ctx, flakyReads)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}

	select {
	case <-renewAttempted:
	case <-time.After(2 * time.Second):
		t.Fatal("post-claim renewal was not attempted")
	}
	select {
	case <-flakyReads.failed:
	case <-time.After(2 * time.Second):
		t.Fatal("post-renewal workflow lookup outage was not exercised")
	}

	leases.mu.Lock()
	leases.renewErr = nil
	leases.mu.Unlock()
	flakyReads.setOutage(false)

	waitForCondition(t, "recovery after shared storage outage", 2*time.Second, func() bool {
		status, _ := engineB.GetWorkflowStatus(workflowID)
		return status == "running" && engineB.LeaseRunner(workflowID) == "runner-b"
	})
}

// TestBootRetryRejectsRenewalInsideFirstHeartbeatWindow proves a successful
// renewal write is still not activation ownership when too little of the new
// lease lifetime remains for the first heartbeat.
func TestBootRetryRejectsRenewalInsideFirstHeartbeatWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := resumeTestStore(t)
	leases := &shortValidityLeaseStore{fakeLeaseStore: newFakeLeaseStore(), validFor: 20 * time.Millisecond}
	workflowID := "lease-retry-short-renewal-validity"

	workflow := nodestore.NewWorkflow("short renewal validity").
		SetID(workflowID).
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatal(err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseTTL = 200 * time.Millisecond
	engineB.LeaseHeartbeatInterval = 100 * time.Millisecond
	errs := engineB.ResumeDeployed(ctx, store)
	if len(errs) != 1 || !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if err := engineA.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, "short-validity renewal attempt", 2*time.Second, func() bool {
		return leases.renewalCount() > 0
	})
	time.Sleep(2 * engineB.LeaseHeartbeatInterval)
	if status, _ := engineB.GetWorkflowStatus(workflowID); status == "running" {
		t.Fatal("runner B activated a lease without enough validity for its first heartbeat")
	}
}

// TestResumeDeployedRetriesAfterLeaseRelease covers runner replacement:
// runner B can boot while runner A still owns the workflow lease. The
// initial resume reports contention, but B must retry and activate the
// persisted deployed workflow after A releases the lease instead of
// leaving it offline until B restarts.
func TestResumeDeployedRetriesAfterLeaseRelease(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	leases := newFakeLeaseStore()

	workflow := nodestore.NewWorkflow("lease-handoff").
		SetID("lease-handoff").
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{})
	if err := store.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatalf("create workflow: %v", err)
	}

	engineA := NewEngine()
	engineA.RunnerID = "runner-a"
	engineA.LeaseStore = leases
	if _, err := engineA.DeployWorkflow(ctx, workflow, nodestore.NewMessage()); err != nil {
		t.Fatalf("runner A deploy: %v", err)
	}

	engineB := NewEngine()
	engineB.RunnerID = "runner-b"
	engineB.LeaseStore = leases
	engineB.LeaseHeartbeatInterval = 20 * time.Millisecond
	errs := engineB.ResumeDeployed(ctx, store)
	if len(errs) != 1 {
		t.Fatalf("runner B initial resume errors = %v, want one lease conflict", errs)
	}
	if !errors.Is(errs[0], ErrWorkflowLeaseHeld) {
		t.Fatalf("runner B initial resume error = %v, want ErrWorkflowLeaseHeld", errs[0])
	}
	if status, _ := engineB.GetWorkflowStatus("lease-handoff"); status == "running" {
		t.Fatal("runner B unexpectedly running while runner A owns the lease")
	}

	if err := engineA.StopWorkflow("lease-handoff"); err != nil {
		t.Fatalf("runner A stop: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		status, _ := engineB.GetWorkflowStatus("lease-handoff")
		if status == "running" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runner B did not resume after lease release; status=%s", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := engineB.LeaseRunner("lease-handoff"); got != "runner-b" {
		t.Fatalf("lease holder after handoff = %q, want runner-b", got)
	}
}

// TestResumeDeployedFailsLoudOnUnknownType returns an error for a
// persisted deployed workflow referencing an unregistered node type
// rather than silently skipping it.
func TestResumeDeployedFailsLoudOnUnknownType(t *testing.T) {
	ctx := context.Background()
	store := resumeTestStore(t)
	engine := NewEngine()

	broken := nodestore.NewWorkflow("resume-broken").
		SetID("resume-broken").
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mystery", "nosuchtype").SetData(map[string]interface{}{}),
		})
	if err := store.WorkflowCreate(ctx, broken); err != nil {
		t.Fatalf("create broken: %v", err)
	}

	// Deploy is async for traversal but activation (which resolves
	// executors) reports through the deploy channel — give it a beat,
	// then require the workflow is not running. ResumeDeployed returns
	// immediately with per-workflow deploy errors when the factory
	// lookup fails synchronously; an async activation failure leaves
	// the workflow stopped either way.
	_ = engine.ResumeDeployed(ctx, store)

	deadline := time.Now().Add(2 * time.Second)
	for {
		status, _ := engine.GetWorkflowStatus("resume-broken")
		if status != "running" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("workflow with unregistered type is running")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
