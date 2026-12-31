# Scout the file workload through the file service

For peers advertising `phantom-file-workload-v1`, agreed single-recipient sends with assigned ranges and coordinator lane support use a connection-only preflight. No synthetic screening/message/queue rounds run in that path. Legacy/exploration APIs remain compatible and retain their existing probes.

Once the three owned associations are ready, the sender measures an isolated synthetic file through `createFileDistribution`, using the same request scheduler, bounded read/hash/send preparation queue, retries, hash verification, and channel payload sender as a user file. The channel sender is shared code, including message-size checks, fragmentation, native queue admission, and cancellation. Reliable queued retry ownership is shared too.

The workload uses the actual agreed chunk size, source read block setting, configured batch size, receiver's local request window/retry limits, and effective queue/message policy. It measures at most one batch per participating lane, rounded down for small files. With Share's 32-chunk batches, 256 KiB chunks, and three lanes, the payload budget is 24 MiB: 8 MiB per lane. Tiny files that cannot supply one agreed chunk per lane skip this measurement.

The synthetic file lives only in an isolated file-service instance. It is never published into the user's distribution inventory or written to Downloads. A bounded verified memory sink discards content after hashing; native Android storage performance remains outside this measurement. Each endpoint retains its local evidence, and the source receives the receiver's report over the authenticated control connection.

The result records the workload settings, source submissions, coalesced retries, peak queued bytes at submission, receiver arrival gaps, completion/failure, and the receiver's actual request settings. Raw clocks are never subtracted across endpoints. Completion means this bounded file workload arrived and verified, not that a lane layout is fastest, long transfers are proven, or link capacity is known. Failures preserve partial evidence. No new polling or recovery timers are introduced; the production file service retains its existing cancellation and bounded request/send deadlines.

No new lane ranking or queue tuning policy is inferred from one trial. Unknown or failed measurements do not manufacture a winning profile; ordinary file-transfer fallback remains available. New peers do not use a low-queue synthetic result as evidence for a different production feeding profile.

Validation covers connection-only setup without synthetic payloads, actual 256 KiB chunks and 4 MiB source reads, a complete real file-service workload on retained associations, failed delivery with partial evidence, cancellation before readiness, ordinary file-transfer regressions, and native Chrome/app file transfers.

## Verified subset selection (workload protocol v2)

A failed workload is no longer handed to the coordinator as a usable fallback association. Receiver rows explicitly record per-lane verification after the real file service completes that lane's range. A repair candidate must have received and verified the entire batch, with zero queued bytes at both endpoints. Arrival counts by themselves, unavailable verification, and stale protocol reports cannot nominate a survivor.

For a nonempty strict subset, both endpoints detach the rejected association's pool-wide failure handlers before either closes it. A prepare/commit/ack exchange retires its native resources and queued synthetic data without releasing the survivors. The subset is then measured again using the baseline queue and message policy, on the same remaining associations. Only successful repeated verification updates the connection plan and coordinator limit. Explicit handoff guards refuse rejected or unverified lanes at either endpoint.

Attempts shrink monotonically and are bounded to three. Trials, rejections and final selection remain in the export. A fully demonstrated failure with no verified subset blocks agreed preparation. Unsupported/missing evidence stays unavailable and can use fresh ordinary connections; it never reuses a failed retained association. Cancellation/generation teardown settles a pending restriction barrier without new polling or recovery timers.

This selects a working bounded configuration. It does not prove that configuration is fastest or that a long internet transfer cannot stall later. Protocol v2 is separately advertised, so a v1 peer is not asked to perform an unsupported retirement exchange.

## Stop a retrying qualification when a verified alternative exists

The isolated workload forwards the production file service's `fileRetry` event. When a different lane has already completed and verified its entire batch, the receiver ends that trial immediately, before the retry is sent. The failed report preserves the retry's lane, chunk index, attempt, receiver-relative time, and verified alternatives. Existing queue/verification checks still determine whether any alternative can be nominated, and the retirement barrier and repeated subset verification remain mandatory.

A retry with no verified alternative does not end the trial early. Ordinary user-file retry settings are unchanged. This removes the second request-deadline wait from qualifying failures; it adds no timer and makes no claim that a retry proves a broken network or the root cause of slow delivery.

## Qualification belongs to a retained association set

An explicit next-file preparation can start a new outgoing qualification after the previous file has released its connections. The old consumed pool is retired at both endpoints, and its peer-demand guard is cleared. File selection does not resume background exploration; only a new send intent can begin another pass. The receiver accepts that fresh one-way intent when it has no active file links, including after a previous send in the opposite direction.

The new pass creates a new scout ID and new associations; only those newly verified sockets are handed to the next file. A bounded retired-ID history rejects delayed init packets from disposed passes. Existing active/busy checks still prevent a new pass from interrupting a file in progress. No periodic rescouting or recovery timer is added.

Regression coverage sends two distinct files in one direction and a third in reverse, verifies their contents, checks a separate qualification and owned handoff for each, and releases their file sockets. The same sequence runs through native Chrome with an independent coordinator.

## Automatic queue comparison (workload protocol v3)

Share opts into `scoutQueueComparison`; SDK callers can select it without changing ordinary file-service defaults. A fresh full association set starts at a 1 MiB high / 512 KiB low queue candidate, then tests the existing 16 MiB / 4 MiB policy twice, then repeats the smaller candidate. All four runs use identical payload bytes, chunk size, read blocks, lane ownership, batch size, and message policy. Each next comparison requires completed verification and a clean local queue.

The smaller candidate is selected only when its slowest observed receiver rate stays within the configured rate-tradeoff budget against the fastest baseline repetition and its worst observed gap is no worse than the best baseline gap. Otherwise the baseline gets a final verification pass. This is a bounded observed tradeoff, not a fastest-policy or link-capacity claim. The exact policy of the final verified trial is carried into the retained production connections, including a verified reduced subset. Unknown/incomparable results cannot manufacture an optimized winner.

A failed trial is never followed by another policy behind the stalled queue. Existing strict-subset retirement still closes rejected associations at both ends; any clean verified survivors must pass another smaller-queue workload before use. Such a repair records an incomplete comparison rather than comparing different lane sets. At most seven trials cover the four comparison runs, optional baseline final verification, and up to two shrinking repairs. Peers advertise v3 separately so older v2 peers cannot enter an unsupported trial sequence.

Each endpoint requests start/end `getStats` observations tagged with scout ID, trial and lane, including selected-pair send-discard counters and observation timing. These observations do not gate file data or pretend to expose kernel queues, congestion windows, or wire loss. Unavailable stats remain explicit. Exports retain up to seven workload reports.

The shared payload sender serializes admission per data channel and reserves the binary payload plus its header. Previously simultaneous callers could all pass the same capacity check before any sent data, and fragmented chunks could interleave on one channel. Tests reproduce both failures against the prior implementation. Read/hash preparation remains independent across channels. Cancellation and existing drain-failure deadlines are retained; no polling or pacing timer is added.

## Retained cancellation and receive-slot evidence

Pool release passes its initiating reason into workload cancellation and over the authenticated release message. If native connection closure arrives before that message, both observations are retained instead of replacing the local failure reason. File closing snapshots include the existing idle deadline/budget, last activity time/reason, queue bytes, and submitted/drained counters; timer behavior is unchanged.

A queue comparison is skipped when the bounded per-lane payload cannot reach the smaller queue boundary. Such a small file still gets one ordinary qualification, with an explicit skipped-comparison reason. This prevents diagnostic exports from running several trials that cannot measure queue depth.

Concurrent scout ranges share the production file service's 32 receive slots. Each lane's request window is capped at its share of that existing pool, so an entirely stalled first lane cannot occupy every slot before the other lanes are tested. Configured and effective per-lane windows are reported separately; no receive-memory capacity is increased. A regression drops the first lane with a full 32-chunk batch and verifies that the other lanes complete and can be retested.

Share retains the latest 16 scout IDs, rather than replacing a peer's prior scout when a returned log starts another send. Per-trial start/end counters, cancellation/release reasons, and file-closing counters survive raw-report rotation and reload.

### Sender failure and receiver verification

The .73 83,187,441-byte run exposed a sender-first failure: two scout lanes had verified 8 MiB each, but a third lane timed out at the sender. The local failure finalized with `receiver: null`, preventing the strict subset selector from using the successful receiver observations.

A local submission error now stops the file driver and requests a matching `fileWorkloadStop` over the authenticated control path. The receiver snapshots its verified lanes and queues and returns the existing workload result. Only then does the sender finalize failure and apply the existing clean-subset restriction and requalification barrier. Missing receiver evidence never qualifies a lane. Cancellation and disconnect still release the pending trial; no new timer or retry loop is added.

The regression freezes one source queue while two lanes complete, verifies that the old local-finalization behavior loses receiver evidence, and requires the repaired path to requalify only lanes 1 and 2. A separate cancellation check covers a lost stop request and rejects wrong-trial and wrong-role requests. This fixes evidence loss during preflight; it does not establish why a real SCTP/UDP association stops draining or guarantee long-file throughput.

### Event-driven exit from a pressured parallel trial

The .74 paired logs show new PC socket-send discards on all three lanes during the parallel trial (367, 634 and 1,194 packets). The retained lane's discard count did not increase during its isolated recheck or the subsequent 83 MB file. This is evidence of local send errors during parallel loading, not proof of a specific errno, buffer size, or the cause of every stall. W3C defines these counters as packets rejected when handed to the socket: https://www.w3.org/TR/webrtc-stats/#dom-rtcicecandidatepairstats-packetsdiscardedonsend .

After a receiver verifies a lane, it now sends one bounded milestone over the authenticated control connection. The sender observes the unfinished lanes once at that event. If an unfinished lane has both queued bytes and a positive send-discard delta on the same selected candidate pair since trial start, the parallel trial ends through the existing receiver-evidence exchange. The existing strict selector then retires unsuccessful associations and independently rechecks the completed subset. This conservative pressure policy does not label the subset fastest or prove rejected lanes permanently unusable.

Old cumulative errors, unavailable counters, resets and changed routes cannot trigger the shortcut. A slow stats call cannot block the existing workload or its existing failure/cancellation paths. At most one observation pass per verified lane is launched; no stats polling, new deadlines, sleeps or retry loop is introduced. If no milestone or usable counter exists, existing qualification remains in force. The recorded `sourcePressure` includes the verified milestone set, queued bytes, before/current identities and validated deltas.

### Selectable queue-budget scope (workload protocol v4)

`scoutQueueBudgetScope` selects `association` (SDK default) or `peer`. With `peer`, the workload queue study treats its 1 MiB tight and 16 MiB baseline high boundaries as totals for the selected file's active associations. Each lane receives an independent equal share, rounded down; low boundaries are divided the same way. A stalled lane cannot borrow another lane's share or hold a shared drain mutex. This controls application queue admission, not kernel capacity or SCTP congestion windows.

The existing four-trial comparison keeps scope, payload, chunks and associations identical. Reports include `profile.queueBudgetScope` and the effective per-lane boundaries. The comparator requires the same scope and observed contrast at the derived tight boundary. A reduced subset receives newly derived shares and must requalify. The exact verified high/low values reach the retained source file channel; the handoff no longer substitutes a fixed 1 MiB policy. Both endpoints must advertise `phantom-file-workload-v4`; ordinary file compatibility is unchanged.

Phantom Share .76 opts into the peer-budget study to test whether limiting the combined feeding envelope avoids the local socket pressure observed with simultaneous per-association budgets. This is an experiment, not an asserted throughput fix. Tests cover summed queue bounds with a permanently stalled lane, derived policies for 1/2/3 lanes, incomparable scopes, subset requalification, and native browser enforcement during a real file transfer. No pacing timer, sleep, byte-rate constant, device-specific profile, or global OS/socket setting is added.

### Progressive lane admission (opt-in)

`scoutProgressiveAdmission: true` on network distribution (or
`fileWorkloadLimits.progressiveAdmission: true` on the scout) starts the production
file-workload qualification on one lane. Only verified completion and empty
application queues allow adding one candidate lane. The per-lane payload remains
fixed across admission trials. This tests staggered workload admission; all ICE
connections are still prepared up front, and it does not promise that Chromium's
hidden packet allowance will remain clear.

Admission profiles carry `laneAdmission: true`. They are excluded from the four
identical queue-comparison trials. A failed expansion uses the existing verified,
clean-subset restriction and re-verification exchange; it cannot admit another
lane. A failed first lane fails closed rather than handing off untested spares.
There are at most two extra admission trials (nine total including the existing
comparison and repair allowance). No sleeps, drain polling, or new deadlines are
added. Receiver validation checks the next trial, prefix extension by one lane,
unchanged per-lane workload, queue-policy rule, and settled clean prior trial.

This requires `phantom-file-workload-v5`; ordinary file compatibility is unchanged.
The SDK leaves the option off by default so callers can select the experiment.

### Measured request windows (opt-in, workload v8)

`scoutRequestWindowComparison: true` replaces the existing queue-depth study with
request-window measurements; it does not append both studies. The SDK defaults
this option off. `scoutRequestWindowCandidates` accepts one to three integer
candidates between 1 and 32, default `[1, 2]`. Candidates are capped by configured
receive limits, live lane count, and available sample chunks, then deduplicated.
These are candidate settings, not a universal optimum or permanent selected value.

The scout uses evidence from the current retained connection generation only.
It surveys each configured candidate once, then confirms a leader whose slowest
observed post-startup interval rate exceeds every alternative's fastest observed
interval rate. The leader must also have a lower worst-case delivery cost than
every alternative's best-case cost (post-startup elapsed time plus the full maximum
observed receive gap). Confirmation must meet both conditions, with observed zero selected-route send discards,
verified chunks, no application retries and empty queues on both sides. A clear
leader can therefore finish after `1,2,2` or `1,2,1`; the losing candidate does not
need a mandatory repeat. Alternatives are observed once, not falsely described as
repeatedly excluded. This is a bounded current-connection observation, not proof
of a universal optimum or a statistical confidence interval.

If no clear leader emerges, the next unconfirmed candidate is chosen from current
late-rate and transport evidence. Each candidate receives at most two measurements;
overlap, missing counters or zero-duration windows cannot produce an early measured
winner. At the measurement budget, an explicit bounded tradeoff or inconclusive
verified fallback settles the study. No device history, saved profile, pacing delay,
new retry timer or absolute throughput target participates.

Samples use a full configured batch unless capped by
`scoutRequestWindowSampleChunks` or available file bytes. The optional
`scoutSmallFileMaxBytes` (default `0`, disabled) is a nonnegative safe integer.
With window comparison enabled, a file at or below a positive threshold qualifies
one chunk per lane at window 1 instead of repeating a throughput study; it reports
a skipped comparison, not a measured optimum. Normal verification and clean-subset
repair still apply. Four receiver-local byte
windows expose late delivery; the first window includes startup and is not used
to rank sustained delivery. Whole-trial rates remain available. Queue boundaries
stay at 1 MiB / 512 KiB throughout the comparison. Reports preserve each decision
through `preflight-window-decision`, including the next requested window, reason,
completed-trial count and observations supporting it.

If the chosen window is not the final trial's current window, it is re-verified
on the same associations before handoff. A failed trial may use the existing
verified clean-subset restriction, then verify the lowest configured candidate
on that subset. It cannot reuse the earlier throughput ranking on changed lanes.
A cancelled, nonclean, or unverified workload cannot qualify a window. The existing
nine-trial bound covers at most six adaptive measurement trials, one selection verification,
and two shrinking repairs. No recovery or pacing timer is introduced.

The selected window is retained with the scout's exact connection generation.
The authenticated file handoff must match the receiver's retained trial value
before claiming the association. Receiver `files.request` calls apply that window
on the initial and subsequent batches. Missing retained associations fail rather
than silently applying a measured policy to a fresh connection. The sender and
coordinator cannot simply advertise a number as enforced.

Reports expose `fileWorkloadWindowComparison`, `connectionPlan.requestPolicy`,
per-trial receiver `deliveryWindows`, whole-trial and late-window rate ranges,
`sourceTransport`, and `preflight-window-applied` at the receiver.
`distributionBatchStarted.requestWindow` records the selected cap on each batch.
This mode requires `phantom-file-workload-v8`; ordinary file compatibility remains.
Native Android transport remains outside this change.

### Controlled preflight-volume comparison

`scoutRequestWindowSampleChunks` optionally caps chunks per lane in the request-window
study (integer 1–64, further bounded by the configured batch and available file bytes).
Omitting it keeps full-batch qualification. It changes synthetic sample volume only:
actual file batch size, negotiated chunk size, queue boundaries, receive slots and
selected request-window enforcement remain unchanged. The receiver validates the
existing workload profile; it need not enable the initiating source's sample cap.

To isolate volume from settings, both diagnostic arms use candidates `[2]`, repeated
twice. Eight chunks per lane give 12 MiB total scout payload; 32 give 48 MiB with
three lanes and 256 KiB chunks. Both retain their own freshly qualified connections.
A single candidate is verified without claiming a comparative optimum. Use fresh
sessions and short/full/full/short order, comparing selection-to-completion time,
not file throughput alone. These are diagnostic controls, not new production defaults.

Share 0.1.80 exposed the two arms through explicit source-page query parameters.
Share 0.1.81 removes those temporary controls and uses eight chunks per lane with
normal adaptive candidate selection. It does not promote the diagnostic `[2]`
setting to a fixed production policy. The SDK default remains full-batch and the
sample cap remains configurable. There are
no public test buttons, new servers, pacing delays or recovery timers. Existing
compatibility transfer transitions report preparing, sharing and sent timestamps;
SDK browser checks additionally report source-clock preparation, transfer and total
milliseconds. Internet performance still requires the real peer path; local Chrome
checks establish protocol, byte-budget and handoff correctness only.

### Adaptive first contact (Share 0.1.82)

Workload v8 agrees on an adaptive measurement profile and sequential trial budget.
The receiver rejects replayed/skipped step numbers and more than two measurements
of a candidate. Selection can follow a completed adaptive study; its exact window
and qualified associations remain mandatory at handoff and in later file batches.
Share keeps the eight-chunk cap and SDK candidate configuration; no fixed two-chunk
production profile or repeat-device history is introduced. Both endpoints need the
updated workload capability for adaptive qualification. The older fixed comparison
function remains available for interpreting earlier experiment results only.
