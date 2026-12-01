---------------------------- MODULE ShardLease ----------------------------
(* Shard read leases (internal/cluster/member/local.go).

   One shard. Raft holds its committed leader and epoch; each node applies
   that topology late, whenever it likes. A node leading the shard asks Raft
   to confirm it; a yes gives it a read lease of Lease ticks of its own
   clock, from when it asked. A node that sees itself become leader at a
   new epoch holds writes for Wait ticks of its own clock. A write is
   acknowledged only if Raft still names its node leader at that epoch
   (the commit-shard round), and only after the wait.

   Clocks: each node's clock runs at a fixed rate of 1 or 2 local ticks per
   real tick, so two clocks differ in rate by at most a factor of two.

   Safety: a read never misses a write acknowledged before the read began. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Lease, Wait, MaxTime, MaxEpoch, MaxWrites

VARIABLES
    now,         \* real time
    clock,       \* node -> local clock
    rate,        \* node -> local ticks per real tick
    leader,      \* Raft's committed shard leader
    epoch,       \* Raft's committed shard epoch
    seen,        \* node -> [leader, epoch] as the node last applied it
    lease,       \* node -> [epoch, until] in that node's clock; until 0 = none
    since,       \* node -> local time it saw itself lead at seen[n].epoch
    store,       \* node -> set of writes it holds
    acked,       \* set of <<write, real ack time>>
    nextWrite,
    stale        \* set once a read missed an acknowledged write

vars == <<now, clock, rate, leader, epoch, seen, lease, since, store, acked, nextWrite, stale>>

Init ==
    /\ now = 0
    /\ clock = [n \in Nodes |-> 0]
    /\ rate \in [Nodes -> {1, 2}]
    /\ leader \in Nodes
    /\ epoch = 1
    /\ seen = [n \in Nodes |-> [leader |-> leader, epoch |-> 1]]
    /\ lease = [n \in Nodes |-> [epoch |-> 0, until |-> 0]]
    /\ since = [n \in Nodes |-> 0]
    /\ store = [n \in Nodes |-> {}]
    /\ acked = {}
    /\ nextWrite = 1
    /\ stale = FALSE

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ clock' = [n \in Nodes |-> clock[n] + rate[n]]
    /\ UNCHANGED <<rate, leader, epoch, seen, lease, since, store, acked, nextWrite, stale>>

\* Raft commits a new leader. Writes are replicated before a handover, so
\* the new leader holds every acknowledged write; the old one may not see
\* later ones.
Handover(m) ==
    /\ epoch < MaxEpoch
    /\ leader' = m
    /\ epoch' = epoch + 1
    /\ store' = [store EXCEPT ![m] = @ \cup {a[1] : a \in acked}]
    /\ UNCHANGED <<now, clock, rate, seen, lease, since, acked, nextWrite, stale>>

\* A node applies the committed topology.
Observe(n) ==
    /\ seen[n] # [leader |-> leader, epoch |-> epoch]
    /\ seen' = [seen EXCEPT ![n] = [leader |-> leader, epoch |-> epoch]]
    /\ since' = IF leader = n /\ seen[n].epoch # epoch
                THEN [since EXCEPT ![n] = clock[n]] ELSE since
    /\ UNCHANGED <<now, clock, rate, leader, epoch, lease, store, acked, nextWrite, stale>>

\* confirm-shard-leader: Raft checks the node and its epoch. The lease runs
\* from the node's clock when it asked; Raft answers no earlier.
Check(n) ==
    /\ seen[n].leader = n
    /\ leader = n /\ epoch = seen[n].epoch
    /\ lease' = [lease EXCEPT ![n] = [epoch |-> seen[n].epoch, until |-> clock[n] + Lease]]
    /\ UNCHANGED <<now, clock, rate, leader, epoch, seen, since, store, acked, nextWrite, stale>>

Write(n) ==
    /\ nextWrite <= MaxWrites
    /\ seen[n].leader = n
    /\ clock[n] >= since[n] + Wait
    /\ leader = n /\ epoch = seen[n].epoch      \* the commit-shard round
    /\ store' = [store EXCEPT ![n] = @ \cup {nextWrite}]
    /\ acked' = acked \cup {<<nextWrite, now>>}
    /\ nextWrite' = nextWrite + 1
    /\ UNCHANGED <<now, clock, rate, leader, epoch, seen, lease, since, stale>>

\* A read under a lease, with no call to Raft. (A read after a fresh Check
\* is the same action taken right after Check.)
Read(n) ==
    /\ seen[n].leader = n
    /\ lease[n].epoch = seen[n].epoch
    /\ clock[n] < lease[n].until
    /\ stale' = (stale \/ \E a \in acked : a[2] < now /\ a[1] \notin store[n])
    /\ UNCHANGED <<now, clock, rate, leader, epoch, seen, lease, since, store, acked, nextWrite>>

Next ==
    \/ Tick
    \/ \E n \in Nodes : Handover(n) \/ Observe(n) \/ Check(n) \/ Write(n) \/ Read(n)

Spec == Init /\ [][Next]_vars

NoStaleRead == ~stale
=============================================================================
