---- MODULE BriefReplication_TTrace_1796605684 ----
EXTENDS Sequences, TLCExt, BriefReplication, Toolbox, BriefReplication_TEConstants, Naturals, TLC

_expression ==
    LET BriefReplication_TEExpression == INSTANCE BriefReplication_TEExpression
    IN BriefReplication_TEExpression!expression
----

_trace ==
    LET BriefReplication_TETrace == INSTANCE BriefReplication_TETrace
    IN BriefReplication_TETrace!trace
----

_inv ==
    ~(
        TLCGet("level") = Len(_TETrace)
        /\
        gcpOf = ((n1 :> 1 @@ n2 :> 0 @@ n3 :> 1))
        /\
        rec = ([term |-> 2, primary |-> n1, inSync |-> {n1, n3}])
        /\
        msgs = ({[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 2, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 1, from |-> 1]})
        /\
        nextId = (2)
        /\
        view = ((n1 :> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]))
        /\
        alive = ((n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE))
        /\
        syncedTerm = ((n1 :> 2 @@ n2 :> 1 @@ n3 :> 2))
        /\
        log = ((n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<>>))
        /\
        low = ((n1 :> 0 @@ n2 :> 0 @@ n3 :> 0))
        /\
        match = ((n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)))
        /\
        knownTerm = ((n1 :> 2 @@ n2 :> 1 @@ n3 :> 2))
        /\
        acked = ({1})
    )
----

_init ==
    /\ match = _TETrace[1].match
    /\ alive = _TETrace[1].alive
    /\ syncedTerm = _TETrace[1].syncedTerm
    /\ log = _TETrace[1].log
    /\ gcpOf = _TETrace[1].gcpOf
    /\ low = _TETrace[1].low
    /\ nextId = _TETrace[1].nextId
    /\ view = _TETrace[1].view
    /\ rec = _TETrace[1].rec
    /\ msgs = _TETrace[1].msgs
    /\ knownTerm = _TETrace[1].knownTerm
    /\ acked = _TETrace[1].acked
----

_next ==
    /\ \E i,j \in DOMAIN _TETrace:
        /\ \/ /\ j = i + 1
              /\ i = TLCGet("level")
        /\ match  = _TETrace[i].match
        /\ match' = _TETrace[j].match
        /\ alive  = _TETrace[i].alive
        /\ alive' = _TETrace[j].alive
        /\ syncedTerm  = _TETrace[i].syncedTerm
        /\ syncedTerm' = _TETrace[j].syncedTerm
        /\ log  = _TETrace[i].log
        /\ log' = _TETrace[j].log
        /\ gcpOf  = _TETrace[i].gcpOf
        /\ gcpOf' = _TETrace[j].gcpOf
        /\ low  = _TETrace[i].low
        /\ low' = _TETrace[j].low
        /\ nextId  = _TETrace[i].nextId
        /\ nextId' = _TETrace[j].nextId
        /\ view  = _TETrace[i].view
        /\ view' = _TETrace[j].view
        /\ rec  = _TETrace[i].rec
        /\ rec' = _TETrace[j].rec
        /\ msgs  = _TETrace[i].msgs
        /\ msgs' = _TETrace[j].msgs
        /\ knownTerm  = _TETrace[i].knownTerm
        /\ knownTerm' = _TETrace[j].knownTerm
        /\ acked  = _TETrace[i].acked
        /\ acked' = _TETrace[j].acked

\* Uncomment the ASSUME below to write the states of the error trace
\* to the given file in Json format. Note that you can pass any tuple
\* to `JsonSerialize`. For example, a sub-sequence of _TETrace.
    \* ASSUME
    \*     LET J == INSTANCE Json
    \*         IN J!JsonSerialize("BriefReplication_TTrace_1796605684.json", _TETrace)

=============================================================================

 Note that you can extract this module `BriefReplication_TEExpression`
  to a dedicated file to reuse `expression` (the module in the 
  dedicated `BriefReplication_TEExpression.tla` file takes precedence 
  over the module `BriefReplication_TEExpression` below).

---- MODULE BriefReplication_TEExpression ----
EXTENDS Sequences, TLCExt, BriefReplication, Toolbox, BriefReplication_TEConstants, Naturals, TLC

expression == 
    [
        \* To hide variables of the `BriefReplication` spec from the error trace,
        \* remove the variables below.  The trace will be written in the order
        \* of the fields of this record.
        match |-> match
        ,alive |-> alive
        ,syncedTerm |-> syncedTerm
        ,log |-> log
        ,gcpOf |-> gcpOf
        ,low |-> low
        ,nextId |-> nextId
        ,view |-> view
        ,rec |-> rec
        ,msgs |-> msgs
        ,knownTerm |-> knownTerm
        ,acked |-> acked
        
        \* Put additional constant-, state-, and action-level expressions here:
        \* ,_stateNumber |-> _TEPosition
        \* ,_matchUnchanged |-> match = match'
        
        \* Format the `match` variable as Json value.
        \* ,_matchJson |->
        \*     LET J == INSTANCE Json
        \*     IN J!ToJson(match)
        
        \* Lastly, you may build expressions over arbitrary sets of states by
        \* leveraging the _TETrace operator.  For example, this is how to
        \* count the number of times a spec variable changed up to the current
        \* state in the trace.
        \* ,_matchModCount |->
        \*     LET F[s \in DOMAIN _TETrace] ==
        \*         IF s = 1 THEN 0
        \*         ELSE IF _TETrace[s].match # _TETrace[s-1].match
        \*             THEN 1 + F[s-1] ELSE F[s-1]
        \*     IN F[_TEPosition - 1]
    ]

=============================================================================



Parsing and semantic processing can take forever if the trace below is long.
 In this case, it is advised to uncomment the module below to deserialize the
 trace from a generated binary file.

\*
\*---- MODULE BriefReplication_TETrace ----
\*EXTENDS IOUtils, BriefReplication, BriefReplication_TEConstants, TLC
\*
\*trace == IODeserialize("BriefReplication_TTrace_1796605684.bin", TRUE)
\*
\*=============================================================================
\*

---- MODULE BriefReplication_TETrace ----
EXTENDS BriefReplication, BriefReplication_TEConstants, TLC

trace == 
    <<
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {},nextId |-> 1,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<>> @@ n2 :> <<>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 1 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<[id |-> 1, t |-> 1]>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 1 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<[id |-> 1, t |-> 1]>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 1 @@ n3 :> 1) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {}]),
    ([gcpOf |-> (n1 :> 1 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<[id |-> 1, t |-> 1]>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 1 @@ n3 :> 1) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 1 @@ n2 :> 1 @@ n3 :> 1),acked |-> {1}]),
    ([gcpOf |-> (n1 :> 1 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<[id |-> 1, t |-> 1]>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 1),acked |-> {1}]),
    ([gcpOf |-> (n1 :> 1 @@ n2 :> 0 @@ n3 :> 0),rec |-> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 2, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 1, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 1),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<[id |-> 1, t |-> 1]>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 1),acked |-> {1}]),
    ([gcpOf |-> (n1 :> 1 @@ n2 :> 0 @@ n3 :> 1),rec |-> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}],msgs |-> {[term |-> 1, type |-> "ack", to |-> n1, from |-> n2, len |-> 1], [term |-> 1, type |-> "ack", to |-> n1, from |-> n3, len |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n2, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 1, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 0, from |-> 1], [log |-> <<[id |-> 1, t |-> 1]>>, term |-> 2, type |-> "rep", from_node |-> n1, to |-> n3, sf |-> 1, from |-> 1]},nextId |-> 2,view |-> (n1 :> [term |-> 2, primary |-> n1, inSync |-> {n1, n3}] @@ n2 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}] @@ n3 :> [term |-> 1, primary |-> n1, inSync |-> {n1, n2, n3}]),alive |-> (n1 :> TRUE @@ n2 :> TRUE @@ n3 :> TRUE),syncedTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 2),log |-> (n1 :> <<[id |-> 1, t |-> 1]>> @@ n2 :> <<[id |-> 1, t |-> 1]>> @@ n3 :> <<>>),low |-> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0),match |-> (n1 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n2 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0) @@ n3 :> (n1 :> 0 @@ n2 :> 0 @@ n3 :> 0)),knownTerm |-> (n1 :> 2 @@ n2 :> 1 @@ n3 :> 2),acked |-> {1}])
    >>
----


=============================================================================

---- MODULE BriefReplication_TEConstants ----
EXTENDS BriefReplication

CONSTANTS n1, n2, n3

=============================================================================

---- CONFIG BriefReplication_TTrace_1796605684 ----
CONSTANTS
    Nodes = { n1 , n2 , n3 }
    MaxOps = 2
    MaxTerm = 3
    MaxMsgs = 5
    AtomicResync = FALSE
    LeaseFencing = TRUE
    FileCopy = FALSE
    n2 = n2
    n3 = n3
    n1 = n1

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
\* Generated on Sun Dec 06 19:08:13 CST 2026