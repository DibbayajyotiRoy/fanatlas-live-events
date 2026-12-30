# FanAtlas technical exercise: written decisions

## 1. The goal that was cancelled after 90 seconds of celebration

The 90 seconds were heard and cannot be taken back, so I would not try to hide it. A human commentator in the same position says "the goal has been ruled out", and the system should do the same.

What the system does at 14:24:30:

- **Store the cancellation and recompute.** `goal_cancelled` is appended to the event log and the match state is rebuilt from the log. The score returns to 0-0 and the goal stays in the timeline, marked as cancelled by e105. This part is built.
- **Tag everything derived with the state it came from.** Each commentary line and each prediction carries the revision of the match state it was made from. The cancellation creates a new revision. Anything not yet played that was built on an older revision and depends on the goal is thrown away, on the server and in the listener's audio queue.
- **Say the correction out loud.** At the next sentence boundary, within a few seconds: "VAR has ruled the goal out. It is still 0-0." Commentary then continues from the corrected state.
- **Recompute predictions, never patch them.** The prediction is calculated again from the corrected state, not adjusted by subtracting the goal's effect, and it replaces the earlier figure with a visible "updated after VAR" note.

What a listener experiences: the celebration, then a short and clear correction, the score back at 0-0, and the prediction moving back with the reason shown. Someone who joins later or looks back at the timeline sees a cancelled goal, never a goal that counted.

Trade-offs:

- **Fast over never wrong.** Holding every goal until it is safe would delay the best moment of the match for all the goals that stand, to protect against the few that do not. I announce at once and correct.
- **Except where a correction is impossible.** A push notification, or anything involving money, waits until play has restarted.
- **Honest over seamless.** The correction is audible. Finishing the current sentence costs a few seconds of stale audio, and I accept that to avoid cutting a voice off mid-word.
- **Keep the history.** The cancelled goal is never deleted, so we can always explain what listeners heard and why.

## 2. One failure to defend against, one to leave

**Defend first: the provider feed going silent.** In the data, a dead feed looks exactly like a quiet spell in the match. Commentary keeps describing a state that is minutes old, predictions stay confidently wrong, and nothing tells anyone. Every other part of the system depends on this input, and replay cannot recover an event that never arrived. In three hours I would add a watchdog on the time since the last message: a provider heartbeat if they offer one, otherwise any event. Past a threshold the match is marked "data delayed", that status goes out on the stream so commentary says so and predictions freeze, and a person is paged. The half of this that sits inside our own system is built: listeners receive a heartbeat saying how fresh the data is, and the readiness check fails when our reader of the event log stalls. Detecting that the provider itself has gone quiet is the missing half.

**Leave unprotected: the single API process and single database.** If the process dies, listeners lose the stream for the seconds a restart takes. Their clients reconnect with the id of the last event they received and replay what they missed from PostgreSQL, so no event is lost. Load is not the likely cause: one process delivered every event to 10,000 local listeners, ten times the brief, in under a second. A database outage is worse, because ingest fails until it returns, and I am knowingly accepting that for launch.

The reason for choosing this way round: a crashed process is loud, short and recovers by itself. A silent feed is quiet and wrong. With time for one defence, I protect against quiet and wrong.

## 3. One thing in the brief that is wrong, unclear or missing

The brief asks for the correct order of events, but the feed gives no reliable way to know it. Timestamps are whole seconds with no date or timezone, and there is no sequence number. So:

- two events in the same second have no defined order;
- a dropped event is invisible. e103 arrived late; had it been lost, nothing would show it;
- a redelivery with different content cannot be told apart from a correction.

What I did: order by event time and break ties by arrival; flag late arrivals; derive the score from events instead of trusting the provider's `score` field; keep the first version when the same id arrives with different content and record the disagreement; assume UTC and pass the date in. What I would do before launch: ask the provider for a per-match sequence number and whether an event can be revised after it is sent.

## 4. What I did not build, and what I would build next

Not built:

- Commentary and prediction generation. I built only the event path they would consume.
- The revision tag on derived output and the listener-side discard described in answer 1.
- The provider half of the feed watchdog from answer 2.
- Authentication on the stream. Ingest has a shared token, with no rotation.
- Alerts. Conflicting redeliveries are logged and recorded, but nothing pages anyone.
- A shared replay cache. Reconnect storms are the first thing to slow down: 5,000 listeners rejoining at once took about 12 seconds.
- Match phases (half-time, full-time), own goals and penalties.
- A load test over a real network. Mine ran on one machine.

Next, in this order: the provider watchdog; revision-tagged commentary and predictions with the spoken correction; alerts on conflicts and warnings; the replay cache; a second API process behind a load balancer, which I tested and which needs no code change because each process reads from PostgreSQL; then a load test over a real network.
