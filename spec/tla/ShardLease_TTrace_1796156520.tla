---- MODULE ShardLease_TTrace_1796156520 ----
EXTENDS Sequences, TLCExt, ShardLease, Toolbox, Naturals, TLC, ShardLease_TEConstants

_expression ==
    LET ShardLease_TEExpression == INSTANCE ShardLease_TEExpression
    IN ShardLease_TEExpression!expression
----

_trace ==
    LET ShardLease_TETrace == INSTANCE ShardLease_TETrace
    IN ShardLease_TETrace!trace
----

_inv ==
    ~(
        TLCGet("level") = Len(_TETrace)
        /\
        leader = (b)
        /\
        stale = (TRUE)
        /\
        rate = ((a :> 1 @@ b :> 2))
        /\
        now = (3)
        /\
        nextWrite = (2)
        /\
        epoch = (2)
        /\
        store = ((a :> {} @@ b :> {1}))
        /\
        clock = ((a :> 3 @@ b :> 6))
        /\
        lease = ((a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]))
        /\
        acked = ({<<1, 2>>})
        /\
        seen = ((a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]))
        /\
        since = ((a :> 0 @@ b :> 0))
    )
----

_init ==
    /\ now = _TETrace[1].now
    /\ seen = _TETrace[1].seen
    /\ store = _TETrace[1].store
    /\ epoch = _TETrace[1].epoch
    /\ rate = _TETrace[1].rate
    /\ nextWrite = _TETrace[1].nextWrite
    /\ stale = _TETrace[1].stale
    /\ leader = _TETrace[1].leader
    /\ clock = _TETrace[1].clock
    /\ lease = _TETrace[1].lease
    /\ acked = _TETrace[1].acked
    /\ since = _TETrace[1].since
----

_next ==
    /\ \E i,j \in DOMAIN _TETrace:
        /\ \/ /\ j = i + 1
              /\ i = TLCGet("level")
        /\ now  = _TETrace[i].now
        /\ now' = _TETrace[j].now
        /\ seen  = _TETrace[i].seen
        /\ seen' = _TETrace[j].seen
        /\ store  = _TETrace[i].store
        /\ store' = _TETrace[j].store
        /\ epoch  = _TETrace[i].epoch
        /\ epoch' = _TETrace[j].epoch
        /\ rate  = _TETrace[i].rate
        /\ rate' = _TETrace[j].rate
        /\ nextWrite  = _TETrace[i].nextWrite
        /\ nextWrite' = _TETrace[j].nextWrite
        /\ stale  = _TETrace[i].stale
        /\ stale' = _TETrace[j].stale
        /\ leader  = _TETrace[i].leader
        /\ leader' = _TETrace[j].leader
        /\ clock  = _TETrace[i].clock
        /\ clock' = _TETrace[j].clock
        /\ lease  = _TETrace[i].lease
        /\ lease' = _TETrace[j].lease
        /\ acked  = _TETrace[i].acked
        /\ acked' = _TETrace[j].acked
        /\ since  = _TETrace[i].since
        /\ since' = _TETrace[j].since

\* Uncomment the ASSUME below to write the states of the error trace
\* to the given file in Json format. Note that you can pass any tuple
\* to `JsonSerialize`. For example, a sub-sequence of _TETrace.
    \* ASSUME
    \*     LET J == INSTANCE Json
    \*         IN J!JsonSerialize("ShardLease_TTrace_1796156520.json", _TETrace)

=============================================================================

 Note that you can extract this module `ShardLease_TEExpression`
  to a dedicated file to reuse `expression` (the module in the 
  dedicated `ShardLease_TEExpression.tla` file takes precedence 
  over the module `ShardLease_TEExpression` below).

---- MODULE ShardLease_TEExpression ----
EXTENDS Sequences, TLCExt, ShardLease, Toolbox, Naturals, TLC, ShardLease_TEConstants

expression == 
    [
        \* To hide variables of the `ShardLease` spec from the error trace,
        \* remove the variables below.  The trace will be written in the order
        \* of the fields of this record.
        now |-> now
        ,seen |-> seen
        ,store |-> store
        ,epoch |-> epoch
        ,rate |-> rate
        ,nextWrite |-> nextWrite
        ,stale |-> stale
        ,leader |-> leader
        ,clock |-> clock
        ,lease |-> lease
        ,acked |-> acked
        ,since |-> since
        
        \* Put additional constant-, state-, and action-level expressions here:
        \* ,_stateNumber |-> _TEPosition
        \* ,_nowUnchanged |-> now = now'
        
        \* Format the `now` variable as Json value.
        \* ,_nowJson |->
        \*     LET J == INSTANCE Json
        \*     IN J!ToJson(now)
        
        \* Lastly, you may build expressions over arbitrary sets of states by
        \* leveraging the _TETrace operator.  For example, this is how to
        \* count the number of times a spec variable changed up to the current
        \* state in the trace.
        \* ,_nowModCount |->
        \*     LET F[s \in DOMAIN _TETrace] ==
        \*         IF s = 1 THEN 0
        \*         ELSE IF _TETrace[s].now # _TETrace[s-1].now
        \*             THEN 1 + F[s-1] ELSE F[s-1]
        \*     IN F[_TEPosition - 1]
    ]

=============================================================================



Parsing and semantic processing can take forever if the trace below is long.
 In this case, it is advised to uncomment the module below to deserialize the
 trace from a generated binary file.

\*
\*---- MODULE ShardLease_TETrace ----
\*EXTENDS IOUtils, ShardLease, TLC, ShardLease_TEConstants
\*
\*trace == IODeserialize("ShardLease_TTrace_1796156520.bin", TRUE)
\*
\*=============================================================================
\*

---- MODULE ShardLease_TETrace ----
EXTENDS ShardLease, TLC, ShardLease_TEConstants

trace == 
    <<
    ([leader |-> a,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 0,nextWrite |-> 1,epoch |-> 1,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 0 @@ b :> 0),lease |-> (a :> [epoch |-> 0, until |-> 0] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> a, epoch |-> 1]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> a,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 0,nextWrite |-> 1,epoch |-> 1,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 0 @@ b :> 0),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> a, epoch |-> 1]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 0,nextWrite |-> 1,epoch |-> 2,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 0 @@ b :> 0),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> a, epoch |-> 1]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 0,nextWrite |-> 1,epoch |-> 2,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 0 @@ b :> 0),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 1,nextWrite |-> 1,epoch |-> 2,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 1 @@ b :> 2),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 2,nextWrite |-> 1,epoch |-> 2,store |-> (a :> {} @@ b :> {}),clock |-> (a :> 2 @@ b :> 4),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 2,nextWrite |-> 2,epoch |-> 2,store |-> (a :> {} @@ b :> {1}),clock |-> (a :> 2 @@ b :> 4),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {<<1, 2>>},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> FALSE,rate |-> (a :> 1 @@ b :> 2),now |-> 3,nextWrite |-> 2,epoch |-> 2,store |-> (a :> {} @@ b :> {1}),clock |-> (a :> 3 @@ b :> 6),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {<<1, 2>>},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)]),
    ([leader |-> b,stale |-> TRUE,rate |-> (a :> 1 @@ b :> 2),now |-> 3,nextWrite |-> 2,epoch |-> 2,store |-> (a :> {} @@ b :> {1}),clock |-> (a :> 3 @@ b :> 6),lease |-> (a :> [epoch |-> 1, until |-> 4] @@ b :> [epoch |-> 0, until |-> 0]),acked |-> {<<1, 2>>},seen |-> (a :> [leader |-> a, epoch |-> 1] @@ b :> [leader |-> b, epoch |-> 2]),since |-> (a :> 0 @@ b :> 0)])
    >>
----


=============================================================================

---- MODULE ShardLease_TEConstants ----
EXTENDS ShardLease

CONSTANTS a, b

=============================================================================

---- CONFIG ShardLease_TTrace_1796156520 ----
CONSTANTS
    Nodes = { a , b }
    Lease = 4
    Wait = 4
    MaxTime = 7
    MaxEpoch = 3
    MaxWrites = 2
    a = a
    b = b

INVARIANT
    _inv

CHECK_DEADLOCK
    \* CHECK_DEADLOCK off because of PROPERTY or INVARIANT above.
    FALSE

INIT
    _init

NEXT
    _next

CONSTANT
    _TETrace <- _trace

ALIAS
    _expression
=============================================================================
\* Generated on Wed Dec 02 01:52:01 IST 2026