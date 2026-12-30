# FanAtlas technical exercise: written decisions

## 1. The goal that was cancelled after 90 seconds of celebration

The system appends the cancellation, rebuilds the match state (0-0, with the goal kept but marked cancelled) and recomputes predictions from that state. Any unplayed commentary built on the goal is dropped, and the listener hears a correction at the next sentence break: "VAR has ruled the goal out. It is still 0-0." The trade-off: I announce goals at once and correct the few that fall, because holding every goal would delay the best moment of the match. Only what cannot be corrected, such as a push notification, waits for the restart.

## 2. One failure to defend against, one to leave

Defend first: the provider feed going silent. It looks exactly like a quiet match, so commentary and predictions stay confidently wrong and nobody is told. A watchdog would mark the match "data delayed", freeze predictions and page a person. Leave unprotected: the single API process and database. That failure is loud and lasts seconds, and listeners reconnect and replay what they missed from PostgreSQL. I protect against quiet and wrong before loud and short.

## 3. One thing in the brief that is wrong, unclear or missing

The brief asks for the correct order of events, but the feed has only whole-second times, no date or timezone, and no sequence number. Two events in the same second have no defined order, and a dropped event is invisible. I order by event time and then arrival, flag late arrivals and derive the score myself. Several things can happen in one second, so I would also add a priority by event type, so that the one that matters most is addressed first: a goal or its cancellation, then a red card, then other cards and substitutions. Today ties are broken only by arrival. Before launch I would ask the provider for a per-match sequence number.

## 4. What I did not build, and what I would build next

Not built: commentary and prediction generation, the provider-silence watchdog, authentication on the stream, alerting, and a shared replay cache for reconnect storms. Next, in this order: the watchdog, revision-tagged commentary with the spoken correction, alerts, the replay cache, then a load test over a real network.
