package noderunner

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	"github.com/dracory/nodestore"
)

type runLocationRecorderNode struct {
	*nodebase.BaseNode
	seen *sync.Map
}

func (n *runLocationRecorderNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if payload, ok := input.GetPayload().(string); ok {
		n.seen.Store(payload, true)
	}
	return input, nil
}

type blockingRunLocationStore struct {
	*FakeDurableStore
	heldID       string
	applyStarted chan struct{}
	unblockApply chan struct{}
	startedOnce  sync.Once
}

func newBlockingRunLocationStore() *blockingRunLocationStore {
	return &blockingRunLocationStore{
		FakeDurableStore: NewFakeDurableStore(),
		applyStarted:     make(chan struct{}),
		unblockApply:     make(chan struct{}),
	}
}

func (s *blockingRunLocationStore) LoadInbox(workflowID string) ([]DurableInboxItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []DurableInboxItem
	for _, id := range s.byWf[workflowID] {
		if id == s.heldID {
			continue
		}
		if row, ok := s.rows[id]; ok {
			out = append(out, row)
		}
	}
	return out, nil
}

func (s *blockingRunLocationStore) ClaimInboxItem(string, string, string, time.Duration) (bool, error) {
	return true, nil
}

func (s *blockingRunLocationStore) RunLocation(context.Context, string, string) (*RunLocationView, error) {
	return nil, fmt.Errorf("not implemented")
}

func (s *blockingRunLocationStore) RunLocations(context.Context, string) ([]RunLocationView, error) {
	return nil, nil
}

func (s *blockingRunLocationStore) RunLocationItem(_ context.Context, workflowID, itemID string) (*RunLocationView, *DurableInboxItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[itemID]
	if !ok || row.WorkflowID != workflowID {
		return nil, nil, nil
	}
	return runLocationTestView(row), &row, nil
}

func (s *blockingRunLocationStore) ApplyRunLocationOperation(_ context.Context, req RunLocationOperationRequest) (*RunLocationView, error) {
	if req.Operation != RunLocationOperationRelease {
		return nil, fmt.Errorf("unsupported operation %q", req.Operation)
	}
	s.startedOnce.Do(func() { close(s.applyStarted) })
	<-s.unblockApply

	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[req.ItemID]
	if !ok || row.WorkflowID != req.WorkflowID {
		return nil, fmt.Errorf("row %s not found", req.ItemID)
	}
	if s.heldID == req.ItemID {
		s.heldID = ""
	}
	return runLocationTestView(row), nil
}

func runLocationTestView(row DurableInboxItem) *RunLocationView {
	return &RunLocationView{
		ID:         row.ID,
		WorkflowID: row.WorkflowID,
		NodeID:     row.NodeID,
		Kind:       RunLocationKindInbox,
		Status:     runLocationStatusPending,
		Sequence:   row.Sequence,
	}
}

func TestRunLocationReleaseSurvivesStopperlessRedeploy(t *testing.T) {
	ctx := context.Background()
	engine := NewEngine()
	store := newBlockingRunLocationStore()
	engine.DurableInboxStore = store
	workflowID := "runloc-redeploy-race"
	seen := &sync.Map{}
	if err := engine.WorkflowEngine.RegisterNodeType("runloc-recorder-test", func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &runLocationRecorderNode{BaseNode: nodebase.NewBaseNode(node), seen: seen}, nil
	}); err != nil {
		t.Fatalf("register recorder: %v", err)
	}
	newWorkflow := func() nodestore.WorkflowInterface {
		return nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("rec", "runloc-recorder-test").SetData(map[string]interface{}{}),
		}).SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "mid", "rec"),
		})
	}

	if _, err := engine.DeployWorkflow(ctx, newWorkflow(), nil); err != nil {
		t.Fatalf("initial deploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow(workflowID) }()

	row := &DurableInboxItem{
		WorkflowID: workflowID,
		NodeID:     "mid",
		Payload:    nodestore.NewMessage().SetPayload("released-across-redeploy"),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := store.FakeDurableStore.SaveInboxItem(row); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	store.mu.Lock()
	store.heldID = row.ID
	store.mu.Unlock()

	opErr := make(chan error, 1)
	go func() {
		_, err := engine.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
			WorkflowID: workflowID,
			ItemID:     row.ID,
			Operation:  RunLocationOperationRelease,
			Operator:   "tester",
		})
		opErr <- err
	}()
	select {
	case <-store.applyStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("release operation did not reach the store")
	}

	redeployErr := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(ctx, newWorkflow(), nil)
		redeployErr <- err
	}()
	select {
	case err := <-redeployErr:
		t.Fatalf("redeploy completed while release mutation was in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(store.unblockApply)

	if err := <-opErr; err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := <-redeployErr; err != nil {
		t.Fatalf("redeploy: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := seen.Load("released-across-redeploy"); ok {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	_, _, events, _ := engine.GetWorkflowSnapshot(workflowID, 0)
	for _, ev := range events {
		t.Logf("event %s %s %s", ev.Level, ev.NodeID, ev.Message)
	}
	t.Fatal("released payload was not delivered across redeploy")
}

type runLocationLeaseStore struct {
	mu      sync.Mutex
	leases  map[string]Lease
	runners map[string]Runner

	blockNextClaim bool
	failNextClaim  bool
	claimStarted   chan struct{}
	unblockClaim   chan struct{}
	blockNextRenew bool
	renewStarted   chan struct{}
	unblockRenew   chan struct{}
	renewCount     int
}

func newRunLocationLeaseStore() *runLocationLeaseStore {
	return &runLocationLeaseStore{
		leases:       map[string]Lease{},
		runners:      map[string]Runner{},
		claimStarted: make(chan struct{}),
		unblockClaim: make(chan struct{}),
		renewStarted: make(chan struct{}),
		unblockRenew: make(chan struct{}),
	}
}

func (s *runLocationLeaseStore) ClaimLease(workflowID, runnerID string, ttl time.Duration) (bool, string, error) {
	s.mu.Lock()
	blocked := s.blockNextClaim
	fail := s.failNextClaim
	s.blockNextClaim = false
	s.failNextClaim = false
	s.mu.Unlock()
	if blocked {
		close(s.claimStarted)
		<-s.unblockClaim
	}
	if fail {
		return false, "", fmt.Errorf("forced lease claim failure")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	lease, ok := s.leases[workflowID]
	if !ok || lease.RunnerID == runnerID || time.Now().After(lease.ExpiresAt) {
		lease.RunnerID = runnerID
		lease.WorkflowID = workflowID
		lease.ExpiresAt = time.Now().Add(ttl)
		lease.Generation++
		s.leases[workflowID] = lease
		return true, "", nil
	}
	return false, lease.RunnerID, nil
}

func (s *runLocationLeaseStore) RenewLease(workflowID, runnerID string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	blocked := s.blockNextRenew
	s.blockNextRenew = false
	s.mu.Unlock()
	if blocked {
		close(s.renewStarted)
		<-s.unblockRenew
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewCount++
	lease, ok := s.leases[workflowID]
	if !ok || lease.RunnerID != runnerID {
		return false, nil
	}
	lease.ExpiresAt = time.Now().Add(ttl)
	s.leases[workflowID] = lease
	return true, nil
}

func (s *runLocationLeaseStore) ReleaseLease(workflowID, runnerID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lease, ok := s.leases[workflowID]; ok && lease.RunnerID == runnerID {
		delete(s.leases, workflowID)
	}
	return nil
}

func (s *runLocationLeaseStore) ListLeases() ([]Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Lease, 0, len(s.leases))
	for _, lease := range s.leases {
		out = append(out, lease)
	}
	return out, nil
}

func (s *runLocationLeaseStore) UpsertRunner(r Runner) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runners[r.RunnerID] = r
	return nil
}

func (s *runLocationLeaseStore) ListRunners() ([]Runner, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Runner, 0, len(s.runners))
	for _, runner := range s.runners {
		out = append(out, runner)
	}
	return out, nil
}

func TestRunLocationReleaseDoesNotLoseQueuedRedeployLease(t *testing.T) {
	ctx := context.Background()
	engine := NewEngine()
	engine.RunnerID = "runloc-lease-runner"
	leases := newRunLocationLeaseStore()
	engine.LeaseStore = leases
	store := newBlockingRunLocationStore()
	engine.DurableInboxStore = store
	workflowID := "runloc-redeploy-lease-race"
	newWorkflow := func() nodestore.WorkflowInterface {
		return nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		})
	}

	if _, err := engine.DeployWorkflow(ctx, newWorkflow(), nil); err != nil {
		t.Fatalf("initial deploy: %v", err)
	}
	row := &DurableInboxItem{
		WorkflowID: workflowID,
		NodeID:     "mid",
		Payload:    nodestore.NewMessage().SetPayload("queued-redeploy-lease"),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := store.FakeDurableStore.SaveInboxItem(row); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	store.mu.Lock()
	store.heldID = row.ID
	store.mu.Unlock()

	opErr := make(chan error, 1)
	go func() {
		_, err := engine.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
			WorkflowID: workflowID,
			ItemID:     row.ID,
			Operation:  RunLocationOperationRelease,
			Operator:   "tester",
		})
		opErr <- err
	}()
	select {
	case <-store.applyStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("release operation did not reach the store")
	}

	redeployErr := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(ctx, newWorkflow(), nil)
		redeployErr <- err
	}()
	select {
	case err := <-redeployErr:
		t.Fatalf("redeploy completed while release mutation was in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := engine.StopWorkflow(workflowID); err != nil {
		t.Fatalf("stop old run while redeploy waits: %v", err)
	}
	close(store.unblockApply)

	if err := <-opErr; err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := <-redeployErr; err != nil {
		t.Fatalf("redeploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow(workflowID) }()
	engine.heartbeatTick()
	if got := engine.LeaseRunner(workflowID); got != engine.RunnerID {
		t.Fatalf("lease runner after queued redeploy = %q, want %q", got, engine.RunnerID)
	}
	if status, _ := engine.GetWorkflowStatus(workflowID); status != "running" {
		t.Fatalf("workflow status after lease heartbeat = %q, want running", status)
	}
}

func TestLeaseLossStopIgnoresNewerRedeployGeneration(t *testing.T) {
	ctx := context.Background()
	engine := NewEngine()
	engine.RunnerID = "runloc-generation-runner"
	leases := newRunLocationLeaseStore()
	engine.LeaseStore = leases
	store := newBlockingRunLocationStore()
	engine.DurableInboxStore = store
	workflowID := "runloc-generation-race"
	newWorkflow := func() nodestore.WorkflowInterface {
		return nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		})
	}

	if _, err := engine.DeployWorkflow(ctx, newWorkflow(), nil); err != nil {
		t.Fatalf("initial deploy: %v", err)
	}
	row := &DurableInboxItem{
		WorkflowID: workflowID,
		NodeID:     "mid",
		Payload:    nodestore.NewMessage().SetPayload("generation-race"),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := store.FakeDurableStore.SaveInboxItem(row); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	store.mu.Lock()
	store.heldID = row.ID
	store.mu.Unlock()

	opErr := make(chan error, 1)
	go func() {
		_, err := engine.ApplyRunLocationOperation(ctx, RunLocationOperationRequest{
			WorkflowID: workflowID,
			ItemID:     row.ID,
			Operation:  RunLocationOperationRelease,
			Operator:   "tester",
		})
		opErr <- err
	}()
	select {
	case <-store.applyStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("release operation did not reach the store")
	}

	redeployErr := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(ctx, newWorkflow(), nil)
		redeployErr <- err
	}()
	select {
	case err := <-redeployErr:
		t.Fatalf("redeploy completed while release mutation was in progress: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	leases.mu.Lock()
	leases.blockNextRenew = true
	leases.blockNextClaim = true
	leases.mu.Unlock()
	heartbeatDone := make(chan struct{})
	go func() {
		engine.heartbeatTick()
		close(heartbeatDone)
	}()
	select {
	case <-leases.renewStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not start renewal")
	}

	// Simulate another runner taking the workflow lease while this
	// heartbeat is inside its renewal call. The old local run remains
	// registered until the replacement deployment supersedes it.
	leases.mu.Lock()
	delete(leases.leases, workflowID)
	leases.mu.Unlock()
	pauseMu := engine.pauseLock(workflowID)
	pauseMu.Lock()
	close(leases.unblockRenew)
	close(store.unblockApply)

	if err := <-opErr; err != nil {
		t.Fatalf("release: %v", err)
	}
	select {
	case <-leases.claimStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("redeploy did not start lease claim")
	}
	pauseMu.Unlock()
	close(leases.unblockClaim)

	select {
	case err := <-redeployErr:
		if err != nil {
			t.Fatalf("redeploy: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("redeploy did not finish")
	}
	defer func() { _ = engine.StopWorkflow(workflowID) }()
	select {
	case <-heartbeatDone:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not finish")
	}

	if got := engine.LeaseRunner(workflowID); got != engine.RunnerID {
		t.Fatalf("lease runner after stale heartbeat = %q, want %q", got, engine.RunnerID)
	}
	if status, _ := engine.GetWorkflowStatus(workflowID); status != "running" {
		t.Fatalf("workflow status after stale heartbeat = %q, want running", status)
	}
}

func TestHeartbeatSkipsContendedWorkflowAndRenewsOthers(t *testing.T) {
	ctx := context.Background()
	engine := NewEngine()
	engine.RunnerID = "heartbeat-independent-runner"
	leases := newRunLocationLeaseStore()
	engine.LeaseStore = leases
	newWorkflow := func(workflowID string) nodestore.WorkflowInterface {
		return nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		})
	}

	for _, workflowID := range []string{"heartbeat-alpha", "heartbeat-beta"} {
		if _, err := engine.DeployWorkflow(ctx, newWorkflow(workflowID), nil); err != nil {
			t.Fatalf("deploy %s: %v", workflowID, err)
		}
	}
	defer func() {
		_ = engine.StopWorkflow("heartbeat-alpha")
		_ = engine.StopWorkflow("heartbeat-beta")
	}()

	leases.mu.Lock()
	leases.blockNextClaim = true
	beta := leases.leases["heartbeat-beta"]
	beta.ExpiresAt = time.Now().Add(50 * time.Millisecond)
	leases.leases["heartbeat-beta"] = beta
	leases.mu.Unlock()

	redeployErr := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(ctx, newWorkflow("heartbeat-alpha"), nil)
		redeployErr <- err
	}()
	select {
	case <-leases.claimStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("redeploy did not start alpha lease claim")
	}

	engine.heartbeatTick()
	leases.mu.Lock()
	betaExpiry := leases.leases["heartbeat-beta"].ExpiresAt
	leases.mu.Unlock()
	if time.Until(betaExpiry) < 5*time.Second {
		t.Fatalf("beta lease was not renewed while alpha claim was contended; expires in %v", time.Until(betaExpiry))
	}

	close(leases.unblockClaim)
	select {
	case err := <-redeployErr:
		if err != nil {
			t.Fatalf("alpha redeploy: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("alpha redeploy did not finish")
	}
}

func TestFailedContendedClaimTriggersImmediateLeaseRecheck(t *testing.T) {
	ctx := context.Background()
	engine := NewEngine()
	engine.RunnerID = "lease-recheck-runner"
	engine.LeaseHeartbeatInterval = time.Hour
	leases := newRunLocationLeaseStore()
	engine.LeaseStore = leases
	workflowID := "lease-recheck-race"
	newWorkflow := func() nodestore.WorkflowInterface {
		return nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		})
	}

	if _, err := engine.DeployWorkflow(ctx, newWorkflow(), nil); err != nil {
		t.Fatalf("initial deploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow(workflowID) }()

	leases.mu.Lock()
	leases.blockNextClaim = true
	leases.failNextClaim = true
	leases.mu.Unlock()
	redeployErr := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(ctx, newWorkflow(), nil)
		redeployErr <- err
	}()
	select {
	case <-leases.claimStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("redeploy did not start lease claim")
	}

	engine.heartbeatTick()
	close(leases.unblockClaim)
	select {
	case err := <-redeployErr:
		if err == nil {
			t.Fatal("redeploy unexpectedly succeeded despite forced claim failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("redeploy did not finish")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		leases.mu.Lock()
		renewCount := leases.renewCount
		leases.mu.Unlock()
		if renewCount > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed claim did not trigger an immediate lease recheck")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if status, _ := engine.GetWorkflowStatus(workflowID); status != "running" {
		t.Fatalf("workflow status after successful lease recheck = %q, want running", status)
	}
}
