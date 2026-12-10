s fixed with request ids: a write the coordinator sends again is now applied once. The full suite passes on the final commit c6b528c9 (brief_full_text_search 176.6 s, tube/cmd/brief 20.4 s), \
as does the race run over the replication, DST, chaos, handoff, file-copy, move and new
  tests (60.6 s).

  How it works

  It follows Tube's client-session design, as you suggested:

  - Name: each node, as coordinator, has a 144-bit random client id (new at each start) and a sequential serial. Every try of a write carries the same name.
  - Kept with the op: the primary puts the name in the op, and every replica that applies the op keeps the name with the op's answer in the same store transaction.
  - Second try: a primary that finds the name answers from it and applies nothing. A rolled-back op takes its name with it.

  One deliberate difference from Tube: there are no registered sessions. Brief has no op that isn't a document write, and replicas trim and get copied independently, so three rules stand in for registration:

  - Floor: each request carries the client's floor (it is done with every serial below), and replicas drop names under it.
  - Forgetting: a replica that forgets a stopped client, or is filled by a page copy, records the seq it forgot under.
  - Token: each request carries a seq that was committed when it was named. A replica that has forgotten above the token refuses the whole request and hands back a fresh token, instead of guessing.


 What changed in behaviour

  - The three red tests from 178d45cd pass: lost answer, late retry after another client's write, primary died before answering.
  - A write the primary applied but could not commit is now retried and answered by the next primary. Before, it ended as "outcome unknown".                             - Each op record and replication frame grows \
by about 45 bytes, and bulk indexing of small documents on a 3-node in-memory cluster is about 5% slower (59 → 62
    µs/doc). My first version cost 27%, so I reworked the storage in 9e72da48: one packed record per request instead of a key per write, and the op's name in one
    field.

  Not covered
                                                                                                                                                                         - An HTTP client that resends its own request\
 still gets a new name each time; op_type=create and if_seq_no protect it, as in OpenSearch.
  - "Outcome unknown" (503) can still happen when a try failed ambiguously and the next primary has to refuse the write. That needs a page copy after the coordinator's
    last answer from the shard, or 2^24 ops committed during one request.
  Verification
                                                                                                                                                                         - Lean (proof/Brief/Requests.lean): for any n\
umber of replicas, clients and requests, a request taken as new has no op in the log, and a kept name's op is in the
    log. No sorry.
  - TLA+ (tla/BriefRequestIds.tla): the small config passes in a complete run (5.4 M states). Turning any one rule off produces a duplicate. The three larger configs
    hit their time caps with no violation, so they are incomplete.                                                                                                       - Tests: retry_test.go has the cluster cases \
and requests_test.go one test per rule. I removed each of 19 rules or pieces of bookkeeping from the code in turn, and
    each removal failed at least one test.

  While re-reading the code I also found and fixed a small coordinator race (red test 90b51f32, fix c6b528c9). A request could be refused for a floor its own
  coordinator sent; it cost a needless round trip, not a double apply.

  Where things are

  - Design: DETAILED_DESIGN.md §7.3c, and the header of requests.go.
  - Proof mapping to code: proof/README.md.
  - Report: .specular-lite/2026-12-09-read-consistency/report.md section 7, left untracked like the rest of that directory.
  - Commits on master: 178d45cd through c6b528c9 (eight).

