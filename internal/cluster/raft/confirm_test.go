package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// ConfirmLeadership must not return until the leader's FSM has applied
// every command committed before the call, however late Apply runs: a
// short delay is covered by waiting for Apply, a long one by the barrier.
func TestConfirmLeadershipWaitsForDelayedApply(t *testing.T) {
	for _, delay := range []time.Duration{5 * time.Millisecond, applyWait / 2, 4 * applyWait} {
		t.Run(delay.String(), func(t *testing.T) {
			c := newTestCluster(t, "node-1", "node-2", "node-3")
			c.bootstrap()
			leader := c.awaitLeader(2 * time.Second)
			if err := leader.SetShardLeader(1, "node-1"); err != nil {
				t.Fatal(err)
			}

			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			hook := func() { <-gate }
			leader.fsm.beforeApply.Store(&hook)
			// Runs before the cluster shuts down, which waits for Apply.
			defer release()

			want := leader.ID()
			proposed := make(chan error, 1)
			go func() { proposed <- leader.SetShardLeader(7, want) }()
			// Wait until the command is committed but held back from Apply.
			deadline := time.Now().Add(2 * time.Second)
			for leader.raft.CommitIndex() <= leader.fsm.appliedIndex() {
				if time.Now().After(deadline) {
					t.Fatal("command never committed")
				}
				time.Sleep(time.Millisecond)
			}

			type result struct {
				err  error
				seen string
			}
			done := make(chan result, 1)
			go func() {
				err := leader.ConfirmLeadership()
				done <- result{err, leader.State().ShardLeader[7]}
			}()
			time.Sleep(delay)
			select {
			case r := <-done:
				t.Fatalf("ConfirmLeadership returned (err %v) while a committed command was unapplied", r.err)
			default:
			}
			release()
			r := <-done
			if r.err != nil {
				t.Fatal(r.err)
			}
			if r.seen != want {
				t.Fatalf("after ConfirmLeadership shard 7 leader is %q, want %q", r.seen, want)
			}
			if err := <-proposed; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A leader cut off from both followers must not confirm leadership, even
// though its FSM is fully applied.
func TestConfirmLeadershipFailsWhenPartitioned(t *testing.T) {
	c := newTestCluster(t, "node-1", "node-2", "node-3")
	c.bootstrap()
	leader := c.awaitLeader(2 * time.Second)
	if err := leader.SetShardLeader(1, leader.ID()); err != nil {
		t.Fatal(err)
	}
	if err := leader.ConfirmLeadership(); err != nil {
		t.Fatalf("healthy leader: %v", err)
	}
	for id, tr := range c.transports {
		if id == leader.ID() {
			tr.DisconnectAll()
			continue
		}
		tr.Disconnect(raft.ServerAddress(leader.ID()))
	}
	// Raft counts any follower reply that arrives after the check starts,
	// even to a heartbeat sent before it. Let replies already on their way
	// when the links were cut land first.
	time.Sleep(20 * time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- leader.ConfirmLeadership() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("partitioned leader confirmed leadership")
		}
	case <-time.After(10 * time.Second):
		t.Fatal(fmt.Sprint("ConfirmLeadership hung on a partitioned leader"))
	}
}
