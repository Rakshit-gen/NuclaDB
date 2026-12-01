package member

import (
	"context"
	"sync"
)

// A shard tenant's gate lets any number of writes in at once, or any
// number of reads, but never both: a read must not see a write that is
// applied locally and still waiting for its replica. Handover fences and
// new followers enter as readers, since all they need is to wait out the
// writes in flight. When one side is waiting, the other side's newcomers
// queue behind it, so a stream of either can't starve the other.
//
// v1.0.0 used a sync.RWMutex with reads on the exclusive side, so reads
// of one shard ran one at a time.
type gate struct {
	mu      sync.Mutex
	held    [2]int
	waiting [2]int
	turn    [2]chan struct{} // closed to admit that side's waiters
}

const (
	writeSide = 0
	readSide  = 1
)

func (g *gate) enter(side int) {
	other := 1 - side
	g.mu.Lock()
	if g.held[other] == 0 && g.waiting[other] == 0 {
		g.held[side]++
		g.mu.Unlock()
		return
	}
	if g.turn[side] == nil {
		g.turn[side] = make(chan struct{})
	}
	turn := g.turn[side]
	g.waiting[side]++
	g.mu.Unlock()
	<-turn // leave counted us in held
}

func (g *gate) leave(side int) {
	other := 1 - side
	g.mu.Lock()
	g.held[side]--
	if g.held[side] == 0 && g.waiting[other] > 0 {
		g.held[other], g.waiting[other] = g.waiting[other], 0
		close(g.turn[other])
		g.turn[other] = nil
	}
	g.mu.Unlock()
}

func (g *gate) write()     { g.enter(writeSide) }
func (g *gate) writeDone() { g.leave(writeSide) }
func (g *gate) read()      { g.enter(readSide) }
func (g *gate) readDone()  { g.leave(readSide) }

// confirmQueue shares one shard's leadership checks among the requests
// waiting for one. A check counts for a caller only if it started after
// the caller asked, so it is as fresh as a check of its own; callers that
// arrive while one is in flight share the next.
type confirmQueue struct {
	mu      sync.Mutex
	running bool
	next    *confirmRound
}

type confirmRound struct {
	done chan struct{}
	err  error
}

// do returns the result of a check run by check that started after this
// call, or ctx's error if that comes first.
func (q *confirmQueue) do(ctx context.Context, check func() error) error {
	q.mu.Lock()
	r := q.next
	if r == nil {
		r = &confirmRound{done: make(chan struct{})}
		q.next = r
	}
	if !q.running {
		q.running = true
		go q.run(check)
	}
	q.mu.Unlock()
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *confirmQueue) run(check func() error) {
	for {
		q.mu.Lock()
		r := q.next
		q.next = nil
		if r == nil {
			q.running = false
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
		r.err = check()
		close(r.done)
	}
}
