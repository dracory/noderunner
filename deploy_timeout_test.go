package noderunner

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nodestore "github.com/dracory/nodestore"
)

type blockingActivationNode struct {
	*BaseNode
	started              chan struct{}
	release              chan struct{}
	activated            atomic.Bool
	stoppedAfterActivate atomic.Bool
}

func (n *blockingActivationNode) Execute(ctx context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	close(n.started)
	<-n.release
	n.activated.Store(true)
	return input, nil
}

func (n *blockingActivationNode) Stop() error {
	if n.activated.Load() {
		n.stoppedAfterActivate.Store(true)
	}
	return nil
}

func TestDeployTimeoutRollsBackLateActivation(t *testing.T) {
	oldDeployTimeout := deployTimeout
	deployTimeout = 50 * time.Millisecond
	defer func() { deployTimeout = oldDeployTimeout }()

	node := &blockingActivationNode{
		BaseNode: NewBaseNode("slow", "blocking-activation-test"),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	engine := NewEngine()
	if err := engine.RegisterNodeType("blocking-activation-test", func(Node, *Engine) (NodeExecutor, error) {
		return node, nil
	}); err != nil {
		t.Fatal(err)
	}
	workflow := &Workflow{
		ID:   "wf-deploy-timeout-rollback",
		Name: "deploy timeout rollback",
		Nodes: []Node{
			{ID: "slow", Type: "blocking-activation-test", Data: map[string]interface{}{}},
		},
	}

	type deployResult struct {
		err error
	}
	result := make(chan deployResult, 1)
	go func() {
		_, err := engine.DeployWorkflow(context.Background(), workflow, NewMessage().SetTimestamp(time.Now()))
		result <- deployResult{err: err}
	}()
	<-node.started

	var deployErr error
	select {
	case got := <-result:
		deployErr = got.err
	case <-time.After(2 * time.Second):
		t.Fatal("deploy did not time out")
	}
	if deployErr == nil || !strings.Contains(deployErr.Error(), "activation timed out") {
		t.Fatalf("deploy error = %v, want activation timeout", deployErr)
	}
	if status, _ := engine.GetWorkflowStatus(workflow.ID); status != "stopped" {
		t.Fatalf("workflow status after timeout rollback = %q, want stopped", status)
	}

	close(node.release)
	waitFor(t, "late activation cleanup", func() bool {
		return node.stoppedAfterActivate.Load()
	})
	if status, _ := engine.GetWorkflowStatus(workflow.ID); status != "stopped" {
		t.Fatalf("workflow status after late activation = %q, want stopped", status)
	}
}

type rollbackRecordingNode struct {
	*BaseNode
	count atomic.Int32
}

func (n *rollbackRecordingNode) Execute(ctx context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	n.count.Add(1)
	return input, nil
}

// TestGenerationRollbackDoesNotStopReplacement proves the generation guard
// used by cancellation/timeout rollback cannot remove a replacement run
// that registered after the snapshotted run.
func TestGenerationRollbackDoesNotStopReplacement(t *testing.T) {
	engine := NewEngine()
	workflow := nodestore.NewWorkflow("replacement").SetID("wf-generation-rollback")
	ctx := context.Background()

	id, oldGen, activated, err := engine.startRun(ctx, workflow, nil, DeployFull, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-activated; err != nil {
		t.Fatal(err)
	}
	_, newGen, activated, err := engine.startRun(ctx, workflow, nil, DeployFull, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-activated; err != nil {
		t.Fatal(err)
	}
	if newGen <= oldGen {
		t.Fatalf("replacement generation %d did not advance past %d", newGen, oldGen)
	}

	stopped, err := engine.stopWorkflow(id, oldGen, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if stopped {
		t.Fatal("stale generation rollback stopped the replacement run")
	}
	if status, _ := engine.GetWorkflowStatus(id); status != "running" {
		t.Fatalf("replacement status = %q, want running", status)
	}
	stopped, err = engine.stopWorkflow(id, newGen, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if !stopped {
		t.Fatal("current generation stop did not proceed")
	}
}

// TestDeployRollbackPreservesMemoryBacklog proves activation rollback is
// distinct from an operator stop: memory-only messages accepted before the
// failed paused redeploy remain available to a later successful deploy.
func TestDeployRollbackPreservesMemoryBacklog(t *testing.T) {
	oldDeployTimeout := deployTimeout
	deployTimeout = 50 * time.Millisecond
	defer func() { deployTimeout = oldDeployTimeout }()

	engine := NewEngine()
	workflowID := "wf-rollback-memory"
	recorder := &rollbackRecordingNode{BaseNode: NewBaseNode("rec", "rollback-recorder-test")}
	if err := engine.RegisterNodeType("rollback-recorder-test", func(Node, *Engine) (NodeExecutor, error) {
		return recorder, nil
	}); err != nil {
		t.Fatal(err)
	}

	var blockersMu sync.Mutex
	var blockers []*blockingActivationNode
	if err := engine.RegisterNodeType("blocking-activation-memory-test", func(Node, *Engine) (NodeExecutor, error) {
		node := &blockingActivationNode{
			BaseNode: NewBaseNode("slow", "blocking-activation-memory-test"),
			started:  make(chan struct{}),
			release:  make(chan struct{}),
		}
		blockersMu.Lock()
		blockers = append(blockers, node)
		blockersMu.Unlock()
		return node, nil
	}); err != nil {
		t.Fatal(err)
	}

	newWorkflow := func(paused bool) nodestore.WorkflowInterface {
		return nodestore.NewWorkflow("rollback memory").SetID(workflowID).SetPaused(paused).SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("slow", "blocking-activation-memory-test"),
			nodestore.NewNode("rec", "rollback-recorder-test"),
		}).SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "slow", "rec"),
		})
	}
	blockerAt := func(i int) *blockingActivationNode {
		blockersMu.Lock()
		defer blockersMu.Unlock()
		if len(blockers) <= i {
			return nil
		}
		return blockers[i]
	}

	firstDeploy := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(context.Background(), newWorkflow(false), nil)
		firstDeploy <- err
	}()
	waitFor(t, "first activation start", func() bool { return blockerAt(0) != nil })
	close(blockerAt(0).release)
	if err := <-firstDeploy; err != nil {
		t.Fatal(err)
	}
	if err := engine.PauseWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{"mem-a", "mem-b", "mem-c"} {
		msgID, _, err := engine.InjectMessage(workflowID, "slow", nodestore.NewMessage().SetPayload(payload))
		if err != nil {
			t.Fatal(err)
		}
		engine.DiscardPending(msgID)
	}
	engine.runMu.Lock()
	backlogBefore := len(engine.pausedMemory[workflowID])
	engine.runMu.Unlock()
	if backlogBefore != 3 {
		t.Fatalf("memory backlog before rollback = %d, want 3", backlogBefore)
	}

	failedDeploy := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(context.Background(), newWorkflow(true), nil)
		failedDeploy <- err
	}()
	waitFor(t, "paused redeploy activation start", func() bool { return blockerAt(1) != nil })
	if err := <-failedDeploy; err == nil || !strings.Contains(err.Error(), "activation timed out") {
		t.Fatalf("paused redeploy error = %v, want activation timeout", err)
	}
	close(blockerAt(1).release)
	waitFor(t, "failed activation cleanup", func() bool { return blockerAt(1).stoppedAfterActivate.Load() })

	engine.runMu.Lock()
	backlogAfter := len(engine.pausedMemory[workflowID])
	engine.runMu.Unlock()
	if backlogAfter != 3 {
		t.Fatalf("memory backlog after rollback = %d, want 3", backlogAfter)
	}

	recoveredDeploy := make(chan error, 1)
	go func() {
		_, err := engine.DeployWorkflow(context.Background(), newWorkflow(false), nil)
		recoveredDeploy <- err
	}()
	waitFor(t, "recovery activation start", func() bool { return blockerAt(2) != nil })
	close(blockerAt(2).release)
	if err := <-recoveredDeploy; err != nil {
		t.Fatal(err)
	}
	waitFor(t, "preserved memory backlog drain", func() bool { return recorder.count.Load() == 3 })
	if err := engine.StopWorkflow(workflowID); err != nil {
		t.Fatal(err)
	}
}
