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
