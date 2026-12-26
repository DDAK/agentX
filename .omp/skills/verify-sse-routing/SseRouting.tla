----------------------------- MODULE SseRouting -----------------------------
(* One existing session UUID, two GET /sse requests, no queued messages.
   "running" includes a spawned task that has not yet entered Agent::run. *)
VARIABLES sender, old, new
vars == <<sender, old, new>>

Init ==
    /\ sender = "none"
    /\ old = "notConnected"
    /\ new = "notConnected"

(* src/api.rs sse_handler: insert under SSE_SENDERS's mutex. The insert
   returns/drops the replaced Sender before the mutex is released. *)
RegisterOld ==
    /\ old = "notConnected"
    /\ sender' = "old"
    /\ old' = "running"
    /\ UNCHANGED new

RegisterNew ==
    /\ old = "running"
    /\ new = "notConnected"
    /\ sender' = "new"
    /\ new' = "running"
    /\ UNCHANGED old

(* src/agent.rs Agent::run: recv() returns None after the only Sender is
   dropped. Returning does not acquire the map mutex; cleanup is separate. *)
OldRunReturns ==
    /\ old = "running"
    /\ sender # "old"
    /\ old' = "returned"
    /\ UNCHANGED <<sender, new>>

NewRunReturns ==
    /\ new = "running"
    /\ sender # "new"
    /\ new' = "returned"
    /\ UNCHANGED <<sender, old>>

(* The task exits without touching the map. Only the next registration
   changes the sender. No more GET requests occur in this bounded run. *)
Done ==
    /\ old = "returned"
    /\ new = "running"
    /\ UNCHANGED vars

Next == RegisterOld \/ RegisterNew \/ OldRunReturns \/ NewRunReturns
        \/ Done

(* src/api.rs post_message looks up this same UUID under the mutex.
   When sender = "none", even well-formed POSTs return 404 before send(). *)
LatestSseSenderRemainsRegistered ==
    IF new # "notConnected" THEN sender = "new"
    ELSE old = "notConnected" \/ sender = "old"
=============================================================================
