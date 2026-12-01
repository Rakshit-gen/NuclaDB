---------------------------- MODULE ShardLease ----------------------------
(* Shard read leases and the write path around them
   (internal/cluster/member/local.go), for one shard.

   Raft holds the shard's leader, its epoch and the committed writes. Each
   node applies that topology late, whenever it likes. A node that sees
   itself lead at a new epoch notes the time and holds writes for Wait
   ticks of its own clock. A leader that Raft confirms gets a read lease of
   Lease ticks, counted from when it sent the check.

   A write goes through separate steps, with topology changes possible
   between any two:
     Admit   waitHandover, against the leadership start the node knows now
     Apply   the write gate: reload topology, refuse unless still leader,
             apply locally
     Commit  the commit-shard round, at the epoch the node sees now (which
             may be newer than at Admit), once another node holds the write
     Ack     reply to the client, after the wait if AckWait
   Followers copy the leader's writes (Replicate). Raft promotes a node
   only if it holds every committed write (PromoteShard), unless
   PromoteCheck is off.

   Clocks. Each node has a monotonic clock and a wall clock, both running
   at a fixed rate of 1 or 2 local ticks per real tick, so two nodes'
   clocks differ in rate by at most 2x.

   Suspension. A process can stop for any length of time between any two
   of its steps (a GC pause, SIGSTOP, a slow scheduler): interleaving
   already allows that, with every clock still running. When the whole
   machine sleeps or its VM is paused, the monotonic clock stops too (Go
   reads CLOCK_MONOTONIC on Linux and mach_absolute_time on macOS, and
   neither counts a suspend). With SleepStopsClock, any tick may leave any
   node's monotonic clock where it was, while its wall clock goes on. With
   WallCheck, a lease must hold on both clocks, as the code checks.

   NoStaleRead: a read never misses a write acknowledged before it. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Nodes, Lease, Wait, MaxTime, MaxEpoch, MaxWrites,
          AckWait, WallCheck, SleepStopsClock, PromoteCheck

VARIABLES
    now,         \* real time
    mono, wall,  \* node -> local clocks
    rate,        \* node -> local ticks per real tick
    leader,      \* Raft: the shard's leader
    epoch,       \* Raft: the shard's epoch
    committed,   \* Raft: writes committed through commit-shard
    seen,        \* node -> [leader, epoch] as the node last applied it
    since,       \* node -> monotonic time it saw itself lead at seen epoch
    lease,       \* node -> lease end on each clock, and its epoch
    store,       \* node -> writes it holds
    writes,      \* writes in progress: [w, n, step]
    acked,       \* writes acknowledged to a client
    nextWrite,
    stale        \* a read missed an acknowledged write

vars == <<now, mono, wall, rate, leader, epoch, committed, seen, since,
          lease, store, writes, acked, nextWrite, stale>>

NoLease == [epoch |-> 0, mono |-> 0, wall |-> 0]

\* Clocks start at Wait, so the first leader has led long enough to write.
Init ==
    /\ now = 0
    /\ mono = [n \in Nodes |-> Wait]
    /\ wall = [n \in Nodes |-> Wait]
    /\ rate \in [Nodes -> {1, 2}]
    /\ leader \in Nodes
    /\ epoch = 1
    /\ committed = {}
    /\ seen = [n \in Nodes |-> [leader |-> leader, epoch |-> 1]]
    /\ since = [n \in Nodes |-> 0]
    /\ lease = [n \in Nodes |-> NoLease]
    /\ store = [n \in Nodes |-> {}]
    /\ writes = {}
    /\ acked = {}
    /\ nextWrite = 1
    /\ stale = FALSE

Leads(n) == seen[n].leader = n
Waited(n) == mono[n] >= since[n] + Wait

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ \E stopped \in IF SleepStopsClock THEN SUBSET Nodes ELSE {{}} :
          mono' = [n \in Nodes |-> IF n \in stopped THEN mono[n] ELSE mono[n] + rate[n]]
    /\ wall' = [n \in Nodes |-> wall[n] + rate[n]]
    /\ UNCHANGED <<rate, leader, epoch, committed, seen, since, lease, store, writes, acked, nextWrite, stale>>

\* Raft makes m leader: a failover, with no fence on the old leader.
Handover(m) ==
    /\ epoch < MaxEpoch
    /\ m # leader
    /\ PromoteCheck => committed \subseteq store[m]
    /\ leader' = m
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<now, mono, wall, rate, committed, seen, since, lease, store, writes, acked, nextWrite, stale>>

\* The node applies the current topology. ledSince is noted before the new
\* state is published, so it is one step here.
Observe(n) ==
    /\ seen[n] # [leader |-> leader, epoch |-> epoch]
    /\ seen' = [seen EXCEPT ![n] = [leader |-> leader, epoch |-> epoch]]
    /\ since' = IF leader = n /\ seen[n].epoch # epoch
                THEN [since EXCEPT ![n] = mono[n]] ELSE since
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, lease, store, writes, acked, nextWrite, stale>>

\* confirm-shard-leader. The code counts the lease from when it sent the
\* check; here send and Raft's answer are one step, which gives the lease
\* a later start and so allows more reads than the code does.
Check(n) ==
    /\ Leads(n)
    /\ leader = n /\ epoch = seen[n].epoch
    /\ lease' = [lease EXCEPT ![n] = [epoch |-> epoch, mono |-> mono[n] + Lease, wall |-> wall[n] + Lease]]
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, store, writes, acked, nextWrite, stale>>

Admit(n) ==
    /\ Leads(n) /\ Waited(n)
    /\ nextWrite <= MaxWrites
    /\ writes' = writes \cup {[w |-> nextWrite, n |-> n, step |-> "admitted"]}
    /\ nextWrite' = nextWrite + 1
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, lease, store, acked, stale>>

Advance(r, step) == writes' = (writes \ {r}) \cup {[r EXCEPT !.step = step]}

Apply(r) ==
    /\ r \in writes /\ r.step = "admitted"
    /\ Leads(r.n)
    /\ store' = [store EXCEPT ![r.n] = @ \cup {r.w}]
    /\ Advance(r, "applied")
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, lease, acked, nextWrite, stale>>

\* A follower that sees n lead copies n's writes.
Replicate(n, m) ==
    /\ n # m
        /\ seen[m].leader = n
    /\ store' = [store EXCEPT ![m] = @ \cup store[n]]
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, lease, writes, acked, nextWrite, stale>>

\* commit-shard: Raft takes it only from the leader at its current epoch,
\* using the epoch the node sees now.
Commit(r) ==
    /\ r \in writes /\ r.step = "applied"
    /\ \E m \in Nodes \ {r.n} : r.w \in store[m]
    /\ leader = r.n /\ epoch = seen[r.n].epoch
    /\ committed' = committed \cup {r.w}
    /\ Advance(r, "committed")
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, seen, since, lease, store, acked, nextWrite, stale>>

Ack(r) ==
    /\ r \in writes /\ r.step = "committed"
    /\ AckWait => Waited(r.n)
    /\ acked' = acked \cup {r.w}
    /\ writes' = writes \ {r}
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, lease, store, nextWrite, stale>>

\* A read under the lease, with no call to Raft. Steps are atomic and
\* ordered, so every write in acked was acknowledged before this read.
Read(n) ==
    /\ Leads(n)
    /\ lease[n].epoch = seen[n].epoch
    /\ mono[n] < lease[n].mono
    /\ WallCheck => wall[n] < lease[n].wall
    /\ stale' = (stale \/ ~(acked \subseteq store[n]))
    /\ UNCHANGED <<now, mono, wall, rate, leader, epoch, committed, seen, since, lease, store, writes, acked, nextWrite>>

Next ==
    \/ Tick
    \/ \E n \in Nodes : \/ Handover(n) \/ Observe(n)
                        \/ Check(n) \/ Admit(n) \/ Read(n)
    \/ \E n, m \in Nodes : Replicate(n, m)
    \/ \E r \in writes : Apply(r) \/ Commit(r) \/ Ack(r)

Spec == Init /\ [][Next]_vars

NoStaleRead == ~stale

\* Raft never commits a write it later loses: every committed write is on
\* the leader.
CommittedOnLeader == committed \subseteq store[leader]

Symmetry == Permutations(Nodes)
=============================================================================
