# abstraction.download contract

Remote profile: the current service methods retain `local` (explicit or
default); the general paired listener does not offer this capability. Retained
capability-specific delegation keeps its existing contract and is separate
from that listener. Held by: `idl/gen/service_test.go`
(`TestDispatcherTableCarriesRemoteProfile`) and `serve/runtime_remote_test.go`
(`TestRemoteRuntimeDescribeUsesLiveGrantAndExplicitServices`).

Binds: `request.thrift`

`request.thrift` defines the download request: the job specification an
application submits with kind `download` to `abstraction.job/acceptance@1`,
naming the artifact's digest and size, its ordered sources and an optional
network-cost constraint. It also names the guarantees a request may require,
`abstraction.download/recoverable-submission@1`,
`abstraction.download/credentials@1`, `abstraction.download/credentials@2` and
`abstraction.download/network-cost@1`, and the extension key
`abstraction.download/waiting@1`. `download.thrift` defines the failure
payloads a job record carries, `abstraction.download/failure@1` and
`abstraction.download/failure@2`. The runner is the part of this module that
executes a download: it claims a job record, moves the bytes or hands them to
a delegate that outlives this process, proves them against their digest,
resumes from what was proven and delivers the file. The record itself is
[abstraction-job](https://github.com/openabstractions/abstraction-job)'s.
[README.md](README.md) is the door: what this module is, how to obtain it,
one example that runs. That page cites rules by their ids and defines none.

## Reading this page

The conventions every OA contract carries are stated once in [CONVENTIONS.md](https://github.com/openabstractions/abstractions/blob/main/idl/CONVENTIONS.md); a rule here that applies one cites its `CONV-` id.

Key words follow idl/CONVENTIONS.md.

A rule id such as `DL-R1` is declared once, in bold brackets before its
title, at the head of the rule it names. A conformance scenario in
[testdata/scenarios/](testdata/scenarios/) cites it in brackets at the end of
its `# expect` line, and a citation that resolves to no rule here is a defect
in one of the two. Prose on this page cites a rule as `DL-R1`, without
brackets. A retired id is never reused; [HISTORY.md](HISTORY.md) keeps it
with the release it left. `HISTORY.md` also carries this contract's design
records, the longer reasons behind several rules, and what was measured and
tested, linked from here and linking back.

| letter | topic |
|---|---|
| R | runner: submission and dispatch, resuming and proving bytes, destinations and the store, scheduling, intent |
| V | version: the validator a resumed request sends |
| K | credential: admitting, applying and delegating a named credential |
| N | network cost: the `unmetered` constraint |
| G | egress: the schemes, redirects and addresses an application's download may reach |
| S | spec: reading, normalising and refusing a spec document and its paths |
| W | wanted: the drop folder a sweep answers |
| E | error and outcome: *not now* against *no*, the failure payloads, the exit status |

`A` (admission), `E` (error and outcome) and `X` (extension) are reserved
with one meaning in every contract (`research/vocabulary/DECISION.md` S12).
`A` and `X` are unused here: admission of a named credential is `DL-K1`,
stated with the other credential rules, and admission of a capability is
`DL-R38`, stated with the other dispatch rules. Every `DL-E` rule decides or
carries how a failure ends, the meaning S12 reserves.

| Prose | Wire (until its own release) |
|---|---|
| destination | `sink` in the spec document (`sink.final`, `sink.partial`), the Go type `Sink`, and the refusal texts `download: sink path …` (DL-S8, DL-S9, DL-S5); `research/vocabulary/RENAME-PLAN.md` §4 schedules the rename with download `request@2` |
| job | `CancelWork`, `ObserveWork`, `ListWork` and `WorkState` of `abstraction.job/acceptance@1`, renamed at `acceptance@2` (RENAME-PLAN §4, first release) |

## Submission and dispatch

**[DL-R24] Required capabilities are honoured.** The runner MUST NOT give a
job to a fetcher or delegate that does not claim every capability the job
`requires`. The in-process HTTP fetcher does not claim
`survives_process_exit`, because it ends with its caller. `requires` is a
placement constraint in the sense of Kubernetes' `nodeSelector` and Nomad's
`constraint`, and the capability names are declared features in
WebDriver's and POSIX's sense. Implementations differ enormously, and the
hop most callers actually run is this process. A caller may require
`resume`, `survives_process_exit`, `verifies_content`, `delegates`, and the
guarantees `request.thrift` names.

**[DL-R38] A capability nothing on the machine would perform is refused at
submission.** The service MUST refuse such a submission before writing a
record, and the refusal MUST say which of three conditions it met. A word
the roster does not offer is a caller's typo and is *no*. Nothing
registered promising the capability is *no*. A delegate promising it with
no runner watching the store is *not now*, because starting a runner serves
the identical request. An unknown capability name MUST be refused: a
capability only ever grants, so an unknown one matches nothing, and the job
would be refused later for the wrong reason. An accepted, unperformable
record stays in the store for a guarantee nobody could keep, and the store
is what an application lists to show a person their downloads.

**[DL-R32] A refusal names the condition that was not met.** Choosing a
fetcher asks two questions: does anything serve this scheme, and does
anything serving it promise these capabilities. A refusal MUST name the
question that failed. Reporting the scheme for both told an application its
URL scheme was wrong while the fetcher for that scheme was registered and
serving.

**[DL-R33] One rule decides who performs a job, and what is published is
that rule's answer.** A delegate is reached only through a runner; on a
machine with no runner watching the store, the head of the delegation chain
is a hop the job will never touch. What is published before a
job exists (`Where()`) MUST be a prediction made by the same rule that
dispatches, answered for a job with no requirements and a destination
anybody could resolve. What is true of one job MUST be read from that job's
own record, its delegation and then its lease, and MUST NOT be predicted
from the machine's configuration. The published string is what an adopter
puts in a status bar. Naming a hop the job never touches tells a person
their download survives closing the application when it does not.

`request.thrift`'s `downstream_recovery_guarantees` roster holds
`abstraction.download/recoverable-submission@1`. An application requests it
through job submission `required_guarantees`. The same identifier is the
adapter's capability claim and the persisted job requirement, carried
unchanged in the record's `requires`; the download request has no second
requirements field.

| Claim | Meaning |
| --- | --- |
| `survives_process_exit` | Execution can continue after the submitting process exits. It does not establish recovery of an uncertain acceptance reply. |
| `abstraction.download/recoverable-submission@1` | Reconcile downstream acceptance under its original owner and stable request key after a lost reply or restart. Reconciliation never submits a new job. |

**[DL-R42] Recoverable submission is claimed only by a path that keeps it.**
A provider MUST NOT accept `abstraction.download/recoverable-submission@1` in
the receipt unless its complete execution path preserves it. An advertising
adapter MUST retain the association between stable request identity,
original arguments and the accepted downstream job for that job's recovery
lifetime, and a fresh adapter instance MUST recover the same external
handle. Reusing an identity with conflicting arguments MUST NOT become
another job. Missing or expired history MUST NOT imply definite
nonacceptance. This trusted claim requires independent behavioural evidence
and grants no identity or authorization.

**[DL-R43] Recovery never submits new work.** When recovery is required,
selection MUST check both the explicit claim and the existing `Locator`
interface before `Start`; method presence alone is insufficient. An absent
or incapable provider MUST refuse before any downstream effect and MUST NOT
fall back to local fetching. After an uncertain `Start`, the runner MUST
retain the original owner and request key. `Locate` returns the existing
handle, proven definite nonacceptance, or uncertainty, and only proven
nonacceptance MAY lead to a new submission decision. An unreachable
adapter, a missing handle, a timeout or unreadable history MUST preserve
uncertainty and MUST NOT authorize another `Start` or a local transfer.
Settled handoffs keep their owner. Cancelling a wait MUST NOT cancel the
accepted job. This requirement uses the existing job admission and adapter
boundaries and defines no adapter IPC server; clients in every language use
the generated guarantee roster with the generated job submission and
receipt interfaces.

## Resuming and proving bytes

**[DL-R1] Resume from what was proven.** The runner MUST resume from the
smaller of the checkpoint's `verified_prefix` and what the file actually
holds. The two differ after a crash: the record is written periodically,
so the file can run ahead of it, and a partial can also be truncated or
missing.

**[DL-R2] The unproven tail is discarded and the hash rebuilt.** The runner
MUST discard the bytes past the resume point and MUST rebuild the hash over
the prefix it keeps. The cost is a sequential read of what is already on
disk, at disk speed, in place of re-downloading it at network speed. A single
stream this process stopped, such as one paused or preempted (DL-R46), keeps
its rolling SHA-256 over exactly the prefix it checkpointed, in the
process's memory. Its resume continues that hash in place of reading the
prefix again when the checkpoint names the same prefix under the same
validators and the partial has the size and modification time the stream
left it with. A restarted process keeps no state and reads the prefix again,
so DL-R40 still proves bytes a crash left. Go only;
`go/hashstate_test.go`.

**[DL-R3] The file is the floor.** The runner MUST NOT delete a partial to
make a record true. A file shorter than its checkpoint claims is kept and
resumed. A file of the right length that a second writer replaced is
accepted anyway, because length is the only witness there is, so refusing
the short case detects no class of corruption and declines the one case
where the damage announced itself. The digest over the whole artifact,
before anything is delivered, is what decides whether the bytes can be
trusted. See [`resume-short-file`](testdata/scenarios/resume-short-file.txt).

**[DL-R4] A checkpoint claiming more than the file holds is cut down.** The
runner MUST reduce the checkpoint to what the file holds, per range when the
checkpoint has holes, and MUST carry on from it.

**[DL-R5] The answer to a Range request the server ignored is never
appended.** When a ranged request is answered `200` with the whole body
from zero, the runner MUST NOT append it. Appending gives a file of
plausible length and impossible content; `curl -C -` does exactly that.

**[DL-R6] Such a body is taken from zero.** The runner MUST discard the
prefix and take that body as the complete artifact from byte zero. The
bytes already moved are wasted and the download still arrives; Chromium
settles it the same way in
`components/download/internal/common/download_utils.cc`. Held by
`go/runner_test.go` `TestRestartsWhenServerIgnoresRange` and
[`wire-ignored-range`](testdata/scenarios/wire-ignored-range.txt).

**[DL-R7] A 206 answers this request only if it names the offset the next
byte goes at.** The runner MUST accept a `206` only when its
`Content-Range` begins at the offset the next byte is written to. Bytes
beginning elsewhere belong at an offset nobody asked about; written where
they were asked for, they put the artifact's content in the wrong place,
which no length check and no transport error can see.

**[DL-R8] A multipart body is never an answer.** The runner MUST NOT accept
a `multipart/byteranges` body. Its boundary line and per-part headers would
be written into the artifact. RFC 9110 permits a server to answer a single
range that way and a coalescing proxy does; the runner never sends a
multi-range request.

**[DL-R9] An unasked 206 is accepted exactly when it starts at zero.** A
`206` answering a request that carried no `Range`, which CDNs send, MUST be
accepted exactly when it starts at zero, because zero is where an unranged
request writes.

**[DL-R10] A response that fails DL-R7 to DL-R9 is thrown away.** The runner
MUST discard such a response and the prefix with it, MUST ask for the
artifact whole, and MUST NOT record the response as an error. Refusing
loses a download the next request would have completed, and asking again
for the same range gets the same unusable answer on every sweep. Held by
[`wire-wrong-offset`](testdata/scenarios/wire-wrong-offset.txt),
[`wire-multipart`](testdata/scenarios/wire-multipart.txt),
[`wire-marked-multipart`](testdata/scenarios/wire-marked-multipart.txt)
(the same MIME body under a correct `Content-Range`, so the media type is
the only thing left standing) and
[`wire-unasked-206`](testdata/scenarios/wire-unasked-206.txt).

**[DL-R11] Every request asks for `identity`.** Every request MUST send
`Accept-Encoding: identity`, and a body that arrives under another content
coding MUST be refused. A digest is over the artifact, and decoding changes
what the bytes are. A request with no `Accept-Encoding` accepts every
coding, and the answer then depends on which language's transport is
underneath. Setting the header is also what turns off Go's transparent
decompression. See [`wire-encoded-body`](testdata/scenarios/wire-encoded-body.txt).

**[DL-R12] That refusal is *not now*.** A mirror, or the same server
tomorrow, may serve the identity that was asked for, so the refusal MUST
leave the job adoptable.

**[DL-R13] Bytes a run proved are written down before the failure is.** The
runner MUST checkpoint the bytes a run proved before it records the run's
failure. The periodic checkpoint fires on a byte count or an interval, so a
transfer that stops before the first one has proven nothing to the store,
and the next owner would re-fetch bytes sitting on the disk in front of it.
The reason this is a rule is in [HISTORY.md](HISTORY.md#dl-r13). See
[`wire-truncated-body`](testdata/scenarios/wire-truncated-body.txt),
[`wire-short-range`](testdata/scenarios/wire-short-range.txt) and
[`wire-undeclared-length`](testdata/scenarios/wire-undeclared-length.txt).

**[DL-R14] A checkpoint only grows.** `done` is the total of every proven
range and a stop offers a prefix; a checkpoint that already knows more MUST
keep what it knows.

**[DL-R34] A range fetched in parallel keeps what it landed.** The runner
MUST checkpoint each range still arriving as the part from its start to the
last byte written, after a sync, every persistence interval and when the
transfer stops. The next owner MUST ask only for the rest of that range, and
so MUST a fallback source in the same run. Go only; held by
`go/serve/range_resume_test.go`.

**[DL-R35] A stopped job is adopted within its [lease](https://openabstractions.github.io/reference.html#concept-job.lease).** An attempt MUST clear
the failure an earlier attempt recorded when it starts and MUST record its
own failure if it fails. Retry backoff (`abstraction-job/CONTRACT.md`
JOB-B2) MUST follow only a failed last attempt. A runtime that stops
gracefully MUST release the lease, and its successor adopts the job on its
first sweep. A runtime that is killed leaves the lease to expire, and the
successor adopts the job within the lease TTL (30 s) plus one sweep. Go
only; `go/serve/range_resume_test.go` holds a graceful successor to 5 s and a
crashed one to the lease plus 5 s.

**[DL-R39] A stalled transfer is checkpointed on time alone.** While a
transfer is open, the runner MUST sync and checkpoint the bytes its file
accepted every `PersistInterval`, including while it waits on a source that
stopped sending. A checkpoint that only a write can trigger leaves the bytes
already on disk unrecorded through that silence, and a crash during it loses
them. A resumed run keeps the checkpoint's proven prefix and truncates
everything past it (DL-R1, DL-R2).

**[DL-R40] Resumed bytes are proven by the digest.** A checkpoint records
how many bytes were synced, and a crash can still leave corrupt bytes inside
that prefix. When a run that started from proven bytes fails its digest, the
runner MUST delete the partial and its checkpoint (DL-R16) and MUST mark the
error `ErrResumedMismatch`, which is *not now*; the next run fetches from
byte zero. The download service's execution profile
`download-http-request-v1` ends a digest mismatch (DL-E17), and only one over
bytes fetched from zero.

**[DL-R41] [Progress](https://openabstractions.github.io/reference.html#concept-job.progress) carries a total when one is known.** A declared artifact
size MUST be the record's `progress.total` before any byte moves. Without a
declared size, the first response that discloses a length MUST set it, and
delivery MUST set it to the delivered size.

**[DL-R15] Bytes that do not match their digest are refused.** The runner
MUST refuse an artifact whose bytes do not match its digest.

**[DL-R16] A refused partial is deleted and the reason recorded.** The
runner MUST delete the partial it refused, leaving no known-bad bytes for
the next runner to resume onto, and MUST record why in the job, where a
person can read it without the log of a process that no longer exists.

**[DL-R17] What a delegate delivered is verified.** After `Finalize`, the
runner MUST hash the delivered file itself and MUST refuse it on a
mismatch. BITS "guarantees that the version of the file it transfers is
consistent based on the file size and time stamp, not content"; a
delegate's success is no evidence the file is right.

**[DL-R18] A delegate disappearing loses no job.** The runner MUST keep a
job whose delegate vanished. BITS reaps jobs after 90 days, discards its
queue database wholesale when corrupt, and machines get rebuilt.

**[DL-R19] A handle that no longer resolves returns the job to `pending`.**
The runner MUST return such a job to `pending` with its sources and
checkpoint intact, so an ordinary in-process run can finish it.

**[DL-R28] Bytes the store already proved are not fetched again.** Before it
opens any source the record names, the runner MUST look in its store for a
finished record with the same digest whose file is still there at the size
it proved, and whose bytes the job may take as DL-R54 allows, and MUST copy
from that file first. Whose destination that file was does not matter: a caller's earlier one, or
a delegate's own `files/`, which the submitter cannot see and the record
cannot name. See [`already-here`](testdata/scenarios/already-here.txt).

For DL-R28, a previous delivery is a candidate. The runner copies or reflinks
it into `<partial>.<job id>.<epoch>.reuse` beside its partial, then checks the
held stage's complete digest and any declared size. The stage inherits the
Windows access list of its folder. A refused candidate leaves the existing
partial and checkpoint for the next source.

The runner delivers from the stage itself. If delivery needs a copy on
another volume, the runner keeps the lease while it makes and verifies that
copy. It renews immediately before each rename and checks that the name
still refers to its verified regular file with one link. A refused renewal,
pause or cancellation prevents the rename. After a successful rename, the
runner records `transferred` with the same epoch. Only after that succeeds
can it remove the same partial in its reserved `work/<id>` location. A
partial beside a library caller's destination stays in place. A renewal
cannot prevent a late rename from replacing a newer destination file.

The runner removes its own stage only while the name still refers to the
same single-link regular file. Only the current lease holder may clean
stages from earlier epochs. It checks each name and identity under the held
store root and removes at most 16 per pass, directly in reserved `work`
for the job whose partial is `work/<id>`. A matching job id, a link, a
changed identity or an unreadable entry leaves the file in place. Earlier
stages elsewhere stay and are named in the run log.

A file source carrying `store` is a reuse hint. An old `store: job` source
is skipped because the runner discovers job copies using DL-R54. Other store
hints use the same staged proof and never supply a range. A file source without
`store` remains an ordinary source. The recorded positions still identify the
sources in provenance, including when a hint is skipped.

Before opening a provider, the runtime checks an explicit jobs root that
runs downloads. It checks the root, `acceptance` and all folders and regular
files in it, `jobs`, `work` and `results` for writers other than this account
and platform administrators. It checks inherited access to ordinary children.
Existing folders and files keep their permissions. Missing folders are created
private. Missing folders above the root are created one at a time beneath held
parents, with the access the platform gives new folders, and keep it. On
Linux each folder that receives a new folder, the root's parent included,
must pass identity's `CheckHeldParent` (ID-D4). A folder another account
can rename entries in refuses these settings, and the refusal names
that folder. An unavailable check refuses these settings, including on
macOS. The managed default root keeps its existing STO-L9 setup.

For migrated work, the provider rereads the checked migration origin from
the operation's journal before the runner writes the sink and again before
each final rename. The runner checks both sink folders from the root down
using the same access rule. Refused folders or unavailable origin evidence
leave the work *not now* (DL-E5), with the partial, destination and job
record kept. Other work continues. On macOS, the migrated folder check
stays unavailable. An executor host without the journal lookup can still
run managed work in its assigned `work/<id>` and `results/<id>` sinks.

**[DL-R44] The download archive is checked before the sources.** A service
runner configured with the person's download archive, a folder the person
names in the Panel and often a NAS share, MUST look there before it opens
any source of a job whose digest is a SHA-256 and that has proven no byte.
Any app whose download job the service admits gets this, with no further
right, as DL-R54 allows. The runner looks for the file under its content
name `sha256/<hex>`, then under the names a stored listing of the folder
records by SHA-256, by the hex in the name and by the job's size. With no
candidate, a folder that answers and a listing over ten minutes old, it
lists the folder again first, within the walk's bounds of 30 seconds and
50,000 entries. It copies
a candidate into the job's own partial file, hashing every byte, and the
app sees the bytes only after the SHA-256 of the whole copy equals the
digest. A content-name entry whose bytes or size differ is renamed to
`sha256/.bad/<hex>` with one log line; another candidate that differs,
stalls or is reached through a link is skipped with one log line. After two
such copies the job goes to its sources. A folder that does not answer
costs one probe of at most three seconds, bounded also by the caller's
deadline, and is not asked again for a minute.

After the sources deliver and verify a file of 50 MB or more, the runner
queues it, and a background copy in the runtime writes it to
`sha256/<hex>.partial` and renames it to `sha256/<hex>`. When the writer
cannot read the folder setting, it keeps the queue and partial copy in place
and publishes nothing. It skips the copy with one log line when the archive
volume's free space after it would fall
below the smaller of 10% of the volume and 50 GB, when the person turned
Keep a copy of new downloads here off, or when the listing records that
SHA-256 under another name. Every archive path is built from the person's
folder and a validated lowercase 64-hex digest. No output, progress,
receipt or error an app sees names the archive folder or a credential; the
runtime opens the share with the person's own logon. The local queue keeps
at most 32 GB, the archive has no per-app quota, and the runtime never
evicts from it. The runtime counts the bytes it wrote for each app in its
own state. The archive is never served in place, and it never fails a job.
A copy that stops part way keeps its bytes as the job's proven prefix, a job
whose proven bytes are one prefix continues from the archive at its end, and
OA's own job tries the archive after its sources when the archive is
measured clearly slower (DL-R56, DL-R57).

For DL-R44, §5 of the 2026-11-30 proofs-and-sources ruling (`decisions/RULING-2026-11-30-proofs-and-sources.md`) supersedes
the previous size-only quarantine criterion. The declared size determines whether
a managed entry fits the request. Moving a managed entry to `.bad` requires a
complete SHA-256 that differs from its content name and a matching held file
occurrence. An entry with the right digest stays available when a request gives
the wrong size.
Read-side verification keeps its bounded total wait. A refusal may leave the
entry rejected in the current process. The refusal schedules neither an archive
scan nor write-back. Background repair runs only for an already queued verified
copy. Write-back verification bounds each idle read and reads at most the initial
held size plus one byte.
It rechecks the archive folder and Keep setting while holding the same
occurrence immediately before moving it. Growth, early EOF, a stall, a change
of occurrence, or loss of that setting leaves the entry in place. Interrupted
hashing restarts from the beginning on a later write-back attempt.

Architect ruling of 2026-11-11, as given:

> Read and write go through any app's download job with no new right, a
> 50 MB floor for copies and a free-space reserve on the NAS.
>
> 1. Read: accepted as is. The membership probe equals DL-R28's local one.
>    Conditions:
>    - The runtime verifies the bytes against the app's digest before the
>      app sees any of them.
>    - On a mismatch it falls back to the internet, renames the bad archive
>      entry to `sha256\.bad\<hash>`, and writes a log line. OA repairs its
>      own folder.
>    - If the NAS is unreachable, it falls back to the internet within the
>      caller-derived timeout.
>
> 2. Copy-into-archive: any app whose job the download service already
>    admits. Third-party apps get what our own adopters get. Content
>    addressing makes write poisoning impossible, since a file under
>    `sha256\<H>` hashes to H, and every reader verifies its own digest
>    anyway. Conditions:
>    - Copy only after the internet download is verified.
>    - Copy only files of 50 MB or more. The archive holds models, per the
>      owner rule.
>    - The runtime does the copy with the NAS credential. The app never gets
>      the NAS path or credential.
>    - Write to a temporary name in the archive, then rename.
>    - Build the path only from a validated lowercase 64-hex digest. No
>      app-supplied path parts.
>
> 3. Caps: a free-space reserve, with no per-app quota.
>    - Skip the copy when the NAS volume's free space after it would fall
>      below the smaller of 10% of the volume and 50 GB.
>    - Keep the 32 GB local copy queue.
>    - Never evict from the archive automatically.
>    - A skipped copy writes one log line.
>    - The Panel's storage page shows the archive size and the per-app
>      bytes written, read from the log or index.
>
> 4. Security review: rides the single R30 pass. Checklist:
>    - verification before hand-off;
>    - digest format validation and path build;
>    - no NAS credential or path in any app-visible output or error;
>    - temporary-then-rename on both sides;
>    - the fallback when the NAS is unreachable or an entry mismatches.

Amended by DL-R54 (2026-11-23).

A confirmed model member is kept at any size, and its job checks the archive
first (DL-R61).

**[DL-R45] A managed download is refused only at the disk's floor.** The
runtime's managed download keeps a floor of free space on the volume that
holds its work: the smaller of 1 GiB and 2% of the volume. A download of
known size MUST be refused, before any byte moves, only when its remaining
bytes would leave less than the floor. The refusal ends the job as failed,
and its failure message names the bytes the download needs, the bytes the
disk has free and the floor, as in `not enough disk space: this download
needs 20.0 GiB and the disk has 12.0 GiB free; OpenAbstractions keeps 1.0
GiB free`. A download of unknown size MUST be admitted. Its writes ask for
room 16 MiB at a time, and it ends the same way before the volume falls
below the floor. A volume whose space the runtime cannot read takes the
download. The larger comfort reserve, the smaller of 20 GiB and 10% of the
volume, never refuses: a download of 64 MiB or more that would leave less
than it writes one log line saying the disk is nearly full. The NAS
archive's reserve in DL-R44 is separate.

## Scheduling

These rules are the 0.9.0 downloads track's stage D1
(`decisions/RULINGS-2026-11-22-0.9.0-packages-downloads-jobs.md` §3). They
are service behaviour. `request.thrift`'s `Request` gains no member.

**[DL-R46] A download's class orders its start.** A record MAY carry
`extensions["abstraction.download/schedule@1"]` (`schedule_extensions`), a
JSON object whose optional `class` is `interactive` (a person or an app is
waiting), `normal` or `background` (prefetch, predictive residency,
updates) (`schedule_classes`). An absent key, an absent class and a class
the list does not name MUST read as `normal`. A writer of the record sets it
at submission. The runtime MAY set a class for work it already accepted: the
Panel's "Download now" raises a job to `interactive` for the person
(DL-O3), and OA's own predictive work is always `background`. A class the runtime sets
outranks the record's own, and the runner writes it into the record the
next time it holds the job's lease. The runner MUST start waiting work
`interactive` first, then `normal`, then `background`. While an
`interactive` job runs or waits, the runner MUST pause every running
`background` transfer at once and start no other. A paused transfer
releases its lease, keeps every byte that landed (DL-R34) and resumes from
them when no `interactive` job runs or waits. Go only;
`go/serve/schedule_test.go` holds an interactive job started during a
background one to at least 80% of a throttled line in its second second. An
app sets its own class at submission, within DL-R52's bounds.

**[DL-R47] Apps take turns within a class.** Within a class, a free slot
MUST go to the app holding fewer running jobs, then to the app whose last
job started longest ago. An app holding half the runner's slots or more
MUST yield a free slot to any other app with work waiting. No slot is left
idle while work waits. The app is the program the provider authenticated as
the job's owner; work with no authenticated owner takes its turns as one
app. A running job keeps its slot when another app's work arrives. Go only;
`go/scheduler_test.go`.

**[DL-R48] At most six connections to one host.** The runtime MUST keep at
most six requests open to one host at once, counted across every job, every
range of each and every redirect hop. A host is a scheme, a lowercased name
and a port other than the scheme's default. A request beyond the sixth
waits for a response body to close. Six is the browsers' limit, and it
keeps OA within hosts' rate limits. Go only; `go/scheduler_test.go`.

**[DL-R49] A host's Retry-After holds every job, and other retries are
jittered.** A 429 or 503 carrying `Retry-After`, as seconds or an
HTTP-date, MUST hold the requests DL-R53 names, from every job, until that
time, for at most 24 hours. A deadline the caller's context carries caps
the wait. A request that would wait 30 s or less waits at the host. A
longer wait ends the attempt retryably without sending it, and its failure
says `server asked to wait <duration>`. A job whose last attempt a host
asked to wait is tried again when that time comes, in place of its retry
backoff. A job whose every source key is held is not started (DL-R53). A host that
fails two or more requests in a row (a transport error, a 5xx, or a 429 or
503 without `Retry-After`) is cooled down for every job together, for a
fully jittered time that doubles with each failure up to 30 s. Any other
answer ends the row. Other retryable failures back off with full jitter:
uniform between 5 s and JOB-B2's bound for the attempt, drawn from the
job's id and epoch so every sweep reads the same time. The cooldown and the
six-connection cap (DL-R48) are per host and live in the runtime's memory.
The `Retry-After` holds outlive a restart as DL-R53 says. Go only;
`go/serve/schedule_test.go` holds that no request reaches a host before its
`Retry-After` time.

**[DL-R50] Two jobs for one digest make one transfer.** While a job runs,
another job with the same artifact digest MUST wait for it, in place of a
transfer of its own, when the waiting job could fetch the running job's first
source itself and meets the bound of every source the running job names
(DL-R54, conditions 2 to 4). For an open first source the waiting job names
that locator without a credential; for a bound one it meets that source's
bound. The store's reuse check decides again when the transfer ends. It
lends the running transfer its class. When the transfer ends, the waiting job takes the bytes
from the store's proven copy (DL-R28), and each destination gets them. Any
other job runs its own transfer: knowing a digest grants no bytes, and a
transfer that opens another app's own server first holds back nobody else's
job. Go only; `go/serve/schedule_test.go` holds that two apps asking for
one digest make the origin send its bytes once.

**[DL-R51] A proven file is offered to OA's model packer.** A runner MAY
carry a `Proven` hook. After a job's bytes are proven against a SHA-256 and
delivered to their final path, from the sources or from the archive
(DL-R44), the runner tells the hook the operation, that absolute path, the
digest, the size and the app that submitted the job when it knows it. The
hook MUST return at once, and nothing it does changes the job: a hook that
panics is recovered, and the job's outcome is already written when it
runs. The runtime's hook queues safetensors and GGUF files for OA's model
packer (provider kit INF-MP15); a delegated (NAS) execution proves its
files on the NAS and tells no hook. Go only; `go/serve/proven_test.go`
holds the hook's calls, and `serve/runtime_modelpack_windows_test.go` the
runtime's queue.

**[DL-R52] An app sets its class at submission.** The download provider
declares `abstraction.download/schedule@1` (`submit_extensions`) settable at
submission, through the extensions of `SubmitWithExtensions` or of a
`SubmitSet` member (abstraction-job JOB-A20). At acceptance it lands in the record as DL-R46 reads it. An app sets
`interactive`, `normal` or `background` for its own jobs with no right and
no prompt: a class orders the person's own downloads and grants no bytes,
credential or egress. An absent field, an absent key, an absent class and a
class `schedule_classes` does not name read as `normal`. Another key is
dropped with one log line (JOB-A20). An app holds at most four jobs as
`interactive` at once, running or waiting: its running interactive jobs
count first, then its waiting ones in the store's order, and a further one
reads as `normal`, with one log line, until one of the four ends. DL-R47's
turns apply within the class. A class the runtime sets (DL-R46), such as the
Panel's "Download now", is outside the app's four. A provider that predates
JOB-A20 answers `SubmitWithExtensions` with `unknown_method`; the SDKs call
Submit once with the same submission and identity, and the job runs
`normal`. An app sets it as the extension named by `submit_extensions`, whose
value is `{"class": <one of schedule_classes>}`; both constants are generated
in every language. In 0.9.0 an app sets
its class once, at submission. Go only; `go/serve/submit_class_test.go`
holds an app's interactive submission pausing its running background job,
its fifth interactive job read as normal and the bounds, and
`abstraction-facade/go/client/jobs_extensions_test.go` the job running
normal behind a provider that predates JOB-A20.

**[DL-R53] A 429 holds one credential at one host.** A 429 carrying
`Retry-After` MUST hold the key of its host and the identity of the
credential the request carried, and no other key. The hold covers every
request to that host that carries the same named credential of the same
account, from every app and job. The identity is the account and the
credential's name, the pair the credential store seals under; the secret
never enters the key. A request carries the credential when its hop applied
it: a redirect to another origin goes without it (DL-K5) and is held as an
anonymous request. Anonymous requests share one key per host. A 503 carrying
`Retry-After` MUST hold the whole host, every key at it. The failure-row
cooldown and the six-connection cap stay per host (DL-R48, DL-R49). A job
whose every source key is held is not started: each source's key is its host
with the credential it names and the account of the app that submitted the
job, or the host's anonymous key. The account is the one the provider
authenticated as the job's owner; a runner without one uses its own
process's account. The runtime keeps the holds that are still ahead in
`download-host-waits.json` in its state folder, written to a temporary name
and renamed over it at each new hold, and reads them when it starts. The
file names each hold's host, and for a 429 the account and the credential's
name, never a secret. It keeps at most 256 holds, the latest ending; an
expired hold is dropped and one past 24 hours is cut to 24 hours. A missing
file holds nothing; an unreadable or malformed one holds nothing and writes
one log line. Go only; `go/serve/holds_test.go` holds that app A's
credentialed 429 leaves app B's anonymous download at that host running, that
an anonymous 429 leaves a credentialed one running, that a 503 holds both,
and that a restarted execution sends a held key nothing before its time.

Reasoning: a server counts a rate limit against the identity it sees, the
token for a credentialed request and the machine's address for an anonymous
one. Two apps using the account's `hf` send one token and share its quota,
so a per-app hold would let the second spend that token's standing during
the wait. A per-host hold would let one app's token limit stop other apps'
anonymous downloads and other tokens. A 503 reports the server's own state,
which every client shares (`decisions/RULINGS-2026-11-23-downloads-d2.md`,
ruling 2).

**[DL-R54] Reused bytes follow the source that delivered them.** A
finished file carries a provenance, read from the sources of its job that
delivered bytes; a redirect target counts as the source that redirected to
it. A source that names no credential and whose locator has no userinfo and
no query is open. One that names no credential and whose locator has
userinfo or a query is bound to that exact locator, as a presigned URL is.
One that names a credential is bound to that credential name at that host
(scheme, name and port, as DL-R48 keys a host). A file assembled from
several sources carries every one of their bounds. A job MUST take a
finished file's bytes, from the store (DL-R28), the archive (DL-R44) or a
running transfer (DL-R50), only when one of these holds:

1. its app is the authenticated owner of the job that fetched them, program
   and account as the job provider authenticated them and never a record
   field. This applies to store records only;
2. the provenance is open;
3. for a locator bound, the job names the identical locator, byte for byte;
4. for a credential bound, the job names a source on that host with that
   credential name, in the account that fetched the bytes (an account
   the provider could not name matches none), DL-K1 admitted
   it, and the applier's `Check` allows it for the job's own source at the
   moment of reuse. That check asks nobody (DL-K4): a rule removed since
   admission stops the reuse and raises no question.

Any other job fetches from its own sources. A job that may not take a copy
sees no trace of it: the copy is not offered, and the job gets no step, no
waiting word, no app-visible log line and no faster path. The runner alone
writes `extensions["abstraction.download/provenance@1"]`
(`provenance_extensions`): `sources`, the indices into the spec's sources
that delivered bytes in any attempt, and `bounds`, the bounds of bytes it
took from another record or an archive entry. Each source is recorded before
it is opened, so the record names a superset of the sources that delivered.
A job that starts with no proven byte starts an empty provenance, which
replaces any value the record carried. A job handed to a delegate, its
delegated delivery and the bytes a delegate leaves for a local resume take
every spec source, since a delegate may fetch from any of them, and keep the
bounds the job had already inherited. A running
transfer's joins (DL-R50) weigh the bounds of bytes it took from the archive
or another record as well as its sources', and the scheduler asks each
`Check` before it takes its own lock. A `Check` that has not answered
within half a second counts as not met for that look, and its answer counts
at a later one. A record without `provenance@1`,
every record from before 0.9.0 among them, takes the bound of every source
in its spec. A `provenance@1` the runner cannot read is reused by its owner
alone. The archive's background copy writes `sha256/<hex>.source` beside an
entry before it renames the entry into place: a JSON object whose `bounds`
name the kind, the host and the credential name, or the SHA-256 of a bound
locator. A credential bound there also names `account`: the lowercase hex
HMAC-SHA-256, under the key of the account whose credential fetched the
bytes, of `abstraction.download/account@2`, one NUL and the entry's
lowercase hex digest. A job meets it when its own account's key gives the
same tag for that digest. The tag differs for every entry, account and
machine, so a reader of the archive learns no account and links no two
entries, and the bound holds in the account and on the machine that
fetched the bytes. The runtime keeps one random 32-byte key for its
account in `download-account.key` in its state folder, written to a
temporary name and linked into place, so two processes starting together
keep one key, and gives it to no other account; the machine
service keeps one key per account. The key never enters the store, the
archive, a record or a log. A missing key, or a file that holds no key, is
replaced by a new one with one log line; a read that fails for another
reason is tried again at the next reuse. After a replacement, bounds tagged
under the lost key are met by no job, and those jobs fetch from their own
sources. A credential bound naming no
account is met by no job. A locator, an account name, a key and a secret
are never written there, and its path is built from the validated digest. Open bytes get no
sidecar, and a sidecar left from an earlier entry is removed. An entry
without a sidecar is open: the person placed it there, or 0.8.x wrote it. A
copy an earlier runtime queued, which carries no provenance, is dropped from
the write-back queue with one log line; the next verified download of those
bytes queues them again. An entry whose sidecar cannot be
read is reused by no job, and the runtime logs one line. Files of the
person's own in the archive are open. A partial copy or a sidecar in
`sha256/`, that folder listed in another case, and a listed file that is the
content-name entry under another name, such as a hard link, are never
candidates. Rule 1 never applies to archive entries,
which are read across machines where app identities do not compare. Go
only; `go/provenance_test.go`, `go/secfix_test.go`,
`go/accountkey_test.go`, `go/archive/provenance_test.go` and
`go/serve/provenance_test.go`
(`decisions/RULINGS-2026-11-23-downloads-d2-amend.md` §2).

**[DL-R54a] A box's job takes only its own box's bytes.** A job an OA box
submitted (identity ID-O1) takes another job's proven bytes only when its own
box fetched them, whatever their provenance, and never fills from the
archive: naming a digest gives a box no file another owner fetched (box
admission ruling of 2026-11-23, §3). Test: `TestABoxTakesOnlyItsOwnBoxsBytes`.

**[DL-R55] A large artifact adapts its segments and re-balances them.** An
artifact of 256 MiB or more (`Runner.SegmentFloor`), on sources that serve
bounded ranges (DL-R34), MUST be fetched by a count of connections that
starts at 4 and grows by one each measurement window (2 s,
`Runner.SegmentWindow`) while the bytes landed per window rise by at least
5%. The count MUST stay at most 16 and at most six for each distinct host
among the serving sources (DL-R48). A step that did not raise the rate is
taken back, and the count then holds for the rest of the run. When no range
of the plan is left to start, a free connection MUST split the range still
arriving with the largest remainder at the midpoint of what remains, when
each half keeps at least 1 MiB, and fetch the second half. The range being
split stops writing at its new end and ends whole there; its proven range,
its landed checkpoints (DL-R34) and any source it falls back to all end at
the new end. A split stays inside one range of the plan, so no request
crosses a boundary a source published, and every range keeps the response
checks of DL-R5 to DL-R10 and the validators of DL-V1, DL-V2 and DL-V4.
Below 256 MiB, `Runner.Connections` fetches the plan's ranges in order and
nothing is split. `Connections` of one keeps every artifact in one stream.
Go only; `go/serve/segments_test.go` holds a 32 MiB artifact, past a
lowered floor, on an origin that throttles each connection, arriving at
least twice as fast as one stream can, and `go/segments_test.go` the split
of a slow range, the count growing to the host cap and a stopped segmented
transfer keeping what landed.

**[DL-R56] OA orders the sources of the requests it builds.** The runtime
MUST keep, per source, a measured rate and a health: the source is a host (a
scheme, a lowercased name and a port other than the scheme's default, as
DL-R48 counts it), and the download archive (DL-R44) is one source. The rate
is the bytes per second every response body open at that source moved
together, smoothed with each new sample weighed 0.3, from a window of at
least 256 KiB that closes after 2 s or when the last body there closes. A
redirect's bytes count for the host the job names. The archive's rate comes
from its copies. The health is the failures in a row: a transport error or a
5xx, ended by any answer below 400. A record is believed for one hour; an
older one reads as unmeasured. The runtime keeps the records in
`download-sources.json` in its state folder, written to a temporary name and
renamed over it at most every 5 s, and reads them when it starts. The file
names each source by its host and the archive by the word `archive`, never a
path, a query or a secret; it keeps at most 256 records, the most recent. A
missing file holds nothing; an unreadable or malformed one holds nothing and
writes one log line. A job one of OA's own programs submitted (Setup,
Catalog, model downloads: an operator program of the runtime's own account,
as the provider authenticated the job's owner) is a request OA built. Its
sources MUST be tried by their measured rate: measured sources trade places
among themselves, fastest first; an unmeasured source keeps its place; a
source with two failures in a row goes after every healthy one. Such a job
checks the archive first, as DL-R44 does, unless the archive's measured rate
is below three quarters of its fastest measured source's; then the archive
is not used for that attempt. Every other job keeps its own order (DL-S15)
and checks the archive first (DL-R44). Go only; `go/sourcerecords_test.go`
and `go/serve/sources_test.go`, which holds an archive preferred when it is
faster and passed over for OA's own job when the records measure it slower.

A job for a confirmed model member checks the archive first whatever its
measured rate (DL-R61).

**[DL-R57] A download continues across the archive and its sources.** A
runner whose archive keeps what it copied MUST checkpoint the archive copy's
bytes as the job's proven prefix every `PersistInterval`, after a sync,
including while the copy is silent, and once more when the copy ends without
the file. A crash then loses at most one persistence interval of them. A
copy that stalls or fails to read keeps its bytes; bytes that differ from the
digest are removed as before (DL-R44). The next attempt continues from that
prefix: from the archive when it answers, which rehashes the prefix and
copies the rest, or from the sources, which ask only for the rest (DL-R1). A
job whose proven bytes are one prefix from its sources is offered to the
archive at the end of that prefix; a job with holes goes to its sources. Each
archive entry's bounds are written into the job's provenance before its first
byte is copied, as a source is marked before it is opened (DL-R54). A digest
mismatch over bytes that crossed the archive and the sources is a resumed
mismatch (DL-R40): the job restarts from zero and is not ended. Go only;
`go/archive_resume_test.go` and `go/archive/resume_test.go`.

**[DL-R58] The job pool adapts to the throughput.** A runner without a
fixed `Workers` count MUST start at most 3 jobs at once (`PoolMin`) and MAY
run up to 8 (`PoolMax`). Every window, 2 s by default (`PoolWindow`), it
measures the bytes all its jobs wrote. While every slot runs a job and more
work waits, it adds one job; it keeps that job when the next window's
throughput rose by at least 5%, and otherwise takes it back and keeps its size
for 30 s. A full pool whose throughput falls below 70% of what it settled at
gives up one job. When the volume holding its downloads has less than 4 GiB
above the disk's floor (DL-R45), the pool returns to 3 jobs. A smaller pool
stops no running job; it starts nothing new until fewer jobs run than its
size. Classes, turns and joins (DL-R46, DL-R47, DL-R50) decide which jobs
fill the slots. Go only; `go/pool_test.go` holds the decisions and
`go/serve/pool_test.go` the served pool growing past 3 jobs on origins that
throttle each connection.

**[DL-R59] A download's rate and ETA come from the service.** The runner
that moves a job's bytes MUST measure its rate from every byte that lands,
across all its segments and the archive's copy, over the last 5 s of the
job's transfer time. The transfer time runs only while the job transfers: a
pause or a preemption stops it, and a resumed job carries its rate on from
the bytes before the pause. A segment that restarts, splits or joins the
count changes the rate only through the bytes it delivers. The ETA is the
bytes left divided by that rate. It appears only once the job's total is
known and the job has transferred for 3 s. The rate, the ETA, the bytes
done and the total live in the runtime's memory beside the record, and a
restart measures again from the next bytes. A large file's ETA is within
15% of the time the rest then takes from its first 10% on, at the rate in
force. Go only; `go/status_test.go` holds the window and the pause, and
`go/serve/eta_test.go` holds the bound on a throttled origin across a rate
change halfway through a file fetched in segments, and the ETA shown at
once after a pause for interactive work.

**[DL-R60] Every waiting download names what holds it.** A download that is
accepted, unfinished and moving no bytes MUST report one waiting word
(abstraction-job JOB-A15) while any of these holds it. Observation reads the
record's own word first (DL-N5), then the runtime's live word.

| Word | Holds the job until |
|---|---|
| `pool:ahead:<n>` | a slot frees; `n` downloads are running or go before it (DL-R46, DL-R47, DL-R58). Every snapshot an app reaches reads `pool:ahead` with no count; the count is the person's, under DL-O2 |
| `pool:interactive` | no `interactive` job runs or waits; a running `background` job paused for one reads it too (DL-R46) |
| `pool:disk` | the disk has room again: the pool keeps 3 jobs near the disk's floor, and this job waits for a slot (DL-R45, DL-R58) |
| `pool:shared` | the running transfer of the same bytes ends, and the job takes them from the store (DL-R50) |
| `server:limit` | one of the host's six connections closes (DL-R48) |
| `server:wait:<unix seconds>` | the time a host's `Retry-After` named, for every source the job may use (DL-R49, DL-R53) |
| `backoff:retry:<unix seconds>` | the job's next try after a failure, or the end of a failing host's cooldown (DL-R49) |
| `network:metered`, `network:unavailable` | as DL-N5 and DL-N8 say |
| `dependency`, `group:staged` | the job service's words (abstraction-job JOB-Y3, JOB-Y5) |

The scheduler writes its words at each look, every 500 ms while jobs run
and at each sweep, and a request names its host wait while it waits. A job
whose request waits at a host beside segments that move bytes reads no
word. A word names no host, locator, credential or other app, and a job that
may not take another job's bytes (DL-R54) never reads `pool:shared`. Go
only; `go/serve/waiting_reasons_test.go` holds each word through the
acceptance provider's `ObserveWork`, and `go/serve/network_test.go` the
network's.

A runtime killed mid-transfer, as a reboot kills it, loses at most one
persistence interval of bytes and one chunk a connection. With adaptive
segments on a disk whose sync takes longer than half an interval, it loses at
most two intervals of bytes and one chunk a connection (DL-R34, DL-R39).
`go/serve/reboot_test.go` kills the service during a single stream and during
adaptive segments, and holds the bytes the origin sends again after the
restart to one interval's worth beyond the open connections' buffers.
`go/checkpoint_rule_test.go` holds a range at its overdue chunk while a slow
checkpoint runs.

**[DL-R61] Download keeps every confirmed model member.** A verified delivery
is a confirmed member when it matches the Job owner's durable accepted model
offer member, or its SHA-256 belongs to a model set pinned by ModelHost,
PyTorch or ModelCatalog. The runtime builds the lookup of compiled pins once
at start. An ordinary request supplies no model-set authority.

The runtime enqueues each confirmed member through the existing chosen
archive writer, with the delivery's provenance. The writer accepts each member
at any size and preserves its archive reserve. Accepted offer downloads keep
the person's explicit choice. Automatic keeps follow Keep a copy of new
downloads. A confirmed transfer that still needs archiving leaves verified
local bytes and a durable chosen record before it publishes a delivered job.
With unreadable settings the destination remains unresolved until it can be
read. Start, native settings changes and queue activity wake the writer. Archive
reserve refusals retain the model member and its partial for a later pass.
For other downloads, the 50 MiB floor stays in force.

A job whose request names a confirmed member checks the archive before its
sources whatever their measured rates. The existing DL-R44 miss, mismatch
and copy limits apply. An isolated runtime whose state names no archive folder
uses the account's download archive. A folder named by its own state takes
precedence. Tests that supply their own archive use that archive.

To prove a complete set, a fresh runtime state restores every member through
private archive-only Download and verifies its bytes. If a member is absent
or fails verification, that restore returns `ErrArchiveRestoreUnavailable`
and opens no other source. Ordinary requests cannot select archive-only work.

**[DL-R62] The archive keeps a model file the person chose.** (Ruling m-2,
`decisions/RULING-2026-12-05-big-batch.md` section 2.) The person keeps one
of OA's model files in the download archive from the Panel's Storage page
(storage `STO-W19`). The copy is a chosen write-back of the file's plain
copy under its content name, at any size, with the archive's reserve, and
it resumes its partial after a restart. A file of a model set OA pins came
from an open source and may make a new entry. Any other file is only
verified against an entry already there, which keeps the provenance its
download recorded (DL-R54), and otherwise answers `unknown_source`. The
archive state records each full hash of the entry equal to its name with
the entry's occurrence: its file and folder identities, size and time.
That record only shows the copy as kept. Removing the PC's copy proves the
archive copy again: the entry is read in full and hashed after the
person's click, and the entry must still be the occurrence that hash read
under the model catalogue's lock. A later download of that file fills
from the archive (DL-R44, DL-R61). Go: `archive.Kept`, `archive.KeepCopy`,
`archive.ProveKept`, `archive.WaitKept`.

## Operator

The person's view of every app's downloads, and the raise behind the Panel's
"Download now". `operator.thrift` defines it as
`abstraction.download/operator@1`, served on the job provider endpoint beside
`abstraction.job/operator@1`. Decided in
`decisions/RULINGS-2026-11-23-downloads-page.md`.

**[DL-O1] Four actions decide the operator, per call.** `resource_actions`
names exactly `abstraction.download/operator.read`, which decides
`ListDownloads`, `abstraction.download/schedule.raise`, which decides
`RaiseOperation`, `abstraction.download/operation.restart`, which decides
`RestartOperation`, and `abstraction.download/partial.delete`, which decides
`DeletePartial`, each on the resource `abstraction.download/operator@1`.
Operator programs hold them by installation, `partial.delete` only the
Panel, and the person's click asks
nothing.
Every call MUST ask the configured rights check, with no cached permit, before
any record is read. With no configured rights check every call is `forbidden`;
a rights check that cannot be obtained is `unavailable` and reads or changes
nothing. `operation.restart` asks any other caller's app one first-use
question, "<App> wants to start other apps' stopped downloads again", and the answer
persists; the other three ask nothing, and any other caller is refused.
The runtime registers all four
beside the job's actions, and the operator programs hold them by
installation when a download executor is composed. `inventory.read` grants
none of them: JOB-A13 keeps the submitting program off every job snapshot and
unit.

**[DL-O2] A row names the app that asked.** `ListDownloads` lists one
`DownloadRow` per JOB-Y10 unit that holds at least one `download`
operation, under `ListAccountUnits`' limit (1 to 64 rows), session, replay and
gap rules. Its cursor is bound to the caller and to this listing, and never
continues another listing nor theirs it. Each call reads at most 256
records, counting every node of every unit it scans, units it leaves out for
holding no download included. A page ends at a unit boundary, and an empty
page that scanned records still advances. Finished units stay listed as
long as the job store holds them. A row's head, group, state, progress,
complete, cancellation_requested, label and failure are the unit's (JOB-Y10);
its other fields cover the unit's download operations:

- `app` is the display title of the program the provider authenticated as
  the unit's owner, from the applications directory. The runtime and its
  operator programs read `OpenAbstractions`. A program the directory does
  not name reads its file's base name without its extension, and a subject
  with no local file reads `Another program`; each fallback writes one log
  line per program per process. The title never carries a path, an account
  or a subject.
- `schedule_class` is the highest class among the unit's unfinished
  downloads, and `raised` is true when the person raised one (DL-O3).
- `paused` is true when every unfinished download carries `pause` intent
  (abstraction-job JOB-A21).
- `bytes_per_second` sums the DL-R59 rates of its transferring downloads,
  and `seconds_left` is the unit's bytes left at that rate, rounded up. It
  appears only when every unfinished download's total is known and a rate
  exists; zero means unknown.
- `waiting` is the word of the first unfinished download by operation id,
  skipping `group:staged` while a member still moves, with
  `pool:ahead:<n>` in full (DL-R60), and `reason` its plain words (DL-O4).
- `refusal` names the egress rule from `refusal_rules` that refused one of
  the unit's downloads, read from its recorded failure: `scheme` (DL-G1),
  `credential` (DL-G2), `redirect` (DL-G3), `address` (DL-G4),
  `local_network` (DL-G5) or `refused_host` (DL-G6).
- `failure` is the unit's, with a message of closed text: DL-G8's plain
  reason for an egress refusal, a fixed sentence for a refused host and for
  the credential rule, the disk floor's sizes (DL-R45), or else the cause in
  words.

A row carries no host, locator, credential name, path, subject or account.

**[DL-O3] "Download now" raises a unit.** `RaiseOperation` reaches what
`PauseOperation` reaches (abstraction-job JOB-A21) and marks every
unfinished download in reach `interactive`, outside its app's four
(DL-R52). The runtime records the raise in
`extensions["abstraction.download/raised@1"]` (`raise_extensions`), the JSON
object `{"class":"interactive"}`, which outranks `schedule@1` and every class
the runtime sets (DL-R46). The runtime alone writes it: it is absent from
`submit_extensions`, so JOB-A20 drops it from a `SubmitWithExtensions` or a
`SetMember` with one log line. Until the runner writes the key into the
record, the next time it holds the job's lease, the runtime keeps the raise
in `download-raises.json` in its state folder, at most 4096 of them, so a
raise outlives a restart. A raise leaves intent unchanged: a paused unit
stays paused. A raise cannot be lowered. The answer is `OperatorIntent`:
`unsupported` when the unit holds no unfinished download,
`already_terminal` when every operation in reach ended, `cancel_requested`
when one carries cancel intent (nothing is recorded), and `requested`
otherwise, including a unit already raised.

**[DL-O4] Plain words come from the service.** `reason` maps each waiting
word to one English phrase of at most 64 bytes. A time argument reads as
the seconds left at read time, rounded up and at least 1, and as whole
minutes, rounded up, from 120 s.

| Word | Reason |
|---|---|
| `intent:paused` | Paused |
| `pool:ahead:<n>` | 1 download ahead; `<n>` downloads ahead |
| `pool:interactive` | Waiting for a more urgent download |
| `pool:disk` | Waiting for disk space |
| `pool:shared` | Getting the same file from another download |
| `server:limit` | Waiting for a free connection to the server |
| `server:wait:<t>` | Server asked to wait 40 s |
| `backoff:retry:<t>` | Trying again in 20 s |
| `network:metered` | Waiting for an unmetered network |
| `network:unavailable` | Waiting for a network |
| `dependency` | Waiting for another job |
| `group:staged` | Waiting for the other files |
| any other word | Waiting |

Go only; `go/serve/operator_test.go` and
`abstraction-facade/go/runtime/download_operator_rights_test.go` hold the
rows, the rules, the budget, the raise and the words.

**[DL-O5] Try again continues the kept bytes.** `RestartOperation`
submits one successor per ended download of the unit: same arguments, the
predecessor's owner scope, a fresh idempotency key in that owner's current
epoch. The successor's record carries `abstraction.download/restarted@1`,
`{"from":"<predecessor id>"}`, which only the runtime writes. The successor's
runner moves the predecessor's `work/<id>` partial and checkpoint into its own
`work/<id>` under its lease, then resumes from the proven prefix (DL-R1). A
predecessor whose partial is gone starts from DL-R44's order. No other path
restarts a cancelled download: the sweep, a reopened page, a setup step and a
recovery never do (DL-R43, JOB-A7).

**[DL-O6] A row says what is kept and where it came from.** `partial_bytes`
sums the bytes the unit's ended downloads keep in OA's work folder. `source`
is `archive`, `this_pc` (the store or another download, DL-R28) or
`internet` when every byte the unit delivered or kept came from that place by
DL-R54's record, and `mixed` otherwise. Its words come from the service
(DL-O4): "From your network folder", "Already on this PC", "From the
internet", "From several places".

**[DL-O7] Delete partial file deletes only OA's work bytes.** `DeletePartial`
removes each ended download's `work/<id>` partial and its DL-R28 stages. It
keeps the job record, whose checkpoint then proves nothing. It answers
`in_use` while a live download continues those bytes. A partial beside an
app's own destination (`<final>.part`, DL-S17) is the app's file and stays.
The bytes cannot be brought back, so the runtime's one gate holds the call
for the person's one question, which names the size and the model; an
elevated caller acts at once (panel calls ruling 2026-12-22 §1.6). A
refusal answers `forbidden` with its reason and deletes nothing.

**[DL-O8] Kept bytes are never unseen.** A unit with `partial_bytes` above
zero stays listed, and job retention never retires its record while its bytes
stay. The Storage page counts these bytes.

## Versions

**[DL-V1] A resumed request names the version it continues.** A bare
`Range` names no file. A source that replaced the artifact answers honestly
with a valid range of something else, and the splice has exactly the right
length and the wrong contents. A ranged request MUST therefore name the
version its proven bytes came from. A validator is scoped to the source that
issued it: a mirror serving the same bytes names them with its own `ETag`
and `Last-Modified`.

**[DL-V2] The validator travels as `If-Range`.** The checkpoint MUST carry
the strong validator the proven bytes came from, and every ranged request to
the source that issued it MUST send it as `If-Range`. The source answers
`206` for the same file and `200`, the whole new one, for a different one,
which DL-R5 and DL-R6 already handle. Single-stream and parallel requests
both apply the issuing source's scope. A job with several sources follows
these rules on its parallel run:

- The checkpoint MUST record the issuing source as `validators.source`.
- A range asked of another source MUST go without the recorded validator.
  The artifact digest guards that range's bytes when the job has one.
- Within one run, each other source MUST be held to the first validators
  it named: they go with its later ranges as `If-Range`, and a range it
  serves under another version is a version change.
- A version change reported by any source MUST end the run, and the
  runner MUST restart it from byte zero once, after clearing the
  checkpoint. The range MUST NOT fail over to the next source. On a job
  without a digest, this restart keeps two versions out of one file.

`validators.source` is the source's `locator` exactly as the job's
`sources` list spells it, scheme included, for example
`"https://host/path"`, and it is compared with each locator byte for byte.
A checkpoint without it sends its validators to every source, as every
checkpoint written before the field did. The single stream records the
issuing source and sends its validators only to that source. A source naming
another version answers `200` and restarts it from byte zero (DL-R6).
File and SMB sources name no validators. A resume holds only the recorded
source to a version; every other
source starts afresh. See `TestAMirrorWithItsOwnValidatorsCompletesTheRun`,
`TestAResumeSendsAValidatorOnlyToTheSourceThatNamedIt`,
`TestAnOwnersVersionChangeRestartsTheRunFromZero` and
`TestAMirrorReplacedMidRunAfterTheOwnerWentDownRestarts`.

**[DL-V3] Only a strong validator is kept.** A weak `ETag` MUST NOT be kept.
It asserts semantic equivalence, and a resume depends on byte equality.

**[DL-V4] `Last-Modified` stands in for a missing `ETag`.** The runner MUST
use `Last-Modified` when there is no usable `ETag`, and only when it is
strong: the response carries a `Date` at least one second later (RFC 9110
section 8.8.2.2). Two versions written within one second share a
`Last-Modified`. A source whose only validator is a `Last-Modified` that is
not strong is recorded as weak, retaining its timestamp for comparison, and
the runner MUST restart such a resume
from byte zero, because neither a bare `Range` nor `If-Range` on that value
can tell the two versions apart. A weak timestamp MUST NOT travel as
`If-Range`. Within a run, the same source strengthening the same timestamp
upgrades its held metadata; a different timestamp or validator remains a
version change. An older weak record without a timestamp cannot prove this
upgrade. See `TestAWeakLastModifiedBecomesStrongWithoutRestart`,
`TestWeakValidatorUpgradeRequiresSameSourceAndVersion`,
`TestSingleStreamScopesValidatorsToTheirSource`,
`TestAWeakLastModifiedResumeNeverSplices`,
`TestAWeakLastModifiedParallelResumeNeverSplices` and
`TestAWeakRestartParallelProgressSurvivesInterruption`.

**[DL-V5] Three date spellings are recognised, by shape.** The accepted
`Last-Modified` spellings MUST be the three RFC 9110 requires a recipient to
accept: IMF-fixdate, `Sun, 06 Nov 1994 08:49:37 GMT`, the only one a sender
may use, and the two obsolete forms `Sunday, 06-Nov-94 08:49:37 GMT` and
`Sun Nov  6 08:49:37 1994`. Recognition MUST be a shape check, and no time
is parsed out of the value except for the DL-V4 comparison with `Date`. The
value is echoed back verbatim and an origin server evaluates `If-Range` by
exact match, so the only question is which spellings are recognised. Each
standard library disagrees about what an HTTP date is: Go's grammar excludes
a three-letter zone the obsolete forms carry, and Python's `email.utils`
parses RFC 2822 with numeric zones. A validator one implementation records
and another drops is a resume that cannot name its version. Go is the one
implementation since 2026-09-17 (`docs/REMOVED.md` entry 10); the rule holds
any second one to the same shapes. See
[`wire-version-changed`](testdata/scenarios/wire-version-changed.txt),
[`wire-version-modified`](testdata/scenarios/wire-version-modified.txt) and
[`wire-obsolete-date`](testdata/scenarios/wire-obsolete-date.txt).

## Destinations and the store

**[DL-R20] A record another machine wrote is worked here.** A relative
destination MUST be resolved against this machine's own view of the store
root. A record written by Windows into `\\nas\models\store` is the same
record a container reading `/store` acts on, with no NAS-specific code
anywhere. A relative destination is the portable form (DL-S5 to DL-S7).

**[DL-R21] A foreign absolute destination is refused.** An absolute
destination MUST be used unchanged by a machine whose convention it is
written in and MUST be refused by any other, as *not now* (DL-E5). Taken
literally, `D:\models\x.gguf` on Linux becomes a file of that name in
whatever directory the process happened to be in.

**[DL-R30] A runner over a store several machines can write refuses an
absolute destination.** Such a runner MUST refuse an absolute destination,
and the refusal MUST be *not now*: the record is valid where it was
written. An absolute path is never joined onto the root, so containment
never sees it, and a path in this machine's own convention is not foreign:
`/etc/cron.d/x` on the NAS passes every lexical check and would be written
with the runner's authority where a record somebody else wrote chose. An
absolute destination is legitimate only for a caller writing to its own
machine, which `Client.Get` to a local path is and an adopted record never
is. See [`deputy-absolute-sink`](testdata/scenarios/deputy-absolute-sink.txt).

**[DL-R22] A destination cannot name the store.** A destination MUST NOT
name the store's own layout (DL-S9). Staying inside the store root is
insufficient: `jobs/<id>.json` and `work/<another id>` are both inside it,
and both would have been written.

**[DL-R23] A job writes one path the store owns.** Inside the store's own
layout, the runner MUST let a job write only its own `work/<id>`.

**[DL-R31] Two paths name one file when the volume says so.** Whether two
destinations name one file is a question about the volume holding them. An
implementation MUST answer it by asking that volume and MUST NOT decide it
from the bytes of the path or from the name of the host operating system.
Every platform furnishes the question: `os.SameFile` in Go,
`os.path.samefile` and `os.path.samestat` in Python,
`std::filesystem::equivalent` in C++17, `java.nio.file.Files.isSameFile` in
Java, which may open both files. All four compare device and inode, or
volume serial and file id. [`go/samepath_test.go`](go/samepath_test.go) is
the reproducer: `TestSamePathAgreesWithTheVolume` names the pairs
implementations were seen disagreeing about (`café` against `CAFÉ`, `K`
U+212A against `k`, NFC against NFD), creates one name, and looks for the
other on the volume under the test. NTFS folds `café` against `CAFÉ` and
holds `K` apart from `k`; APFS folds both; ext4 folds neither; a
case-sensitive APFS volume, a `mount -o casefold` ext4 and an SMB share each
falsify any rule read off the host's name. Two records for one file are two
leases, two partials and two writers racing into it. One record for two
files hands the caller a job fetching a different file and says nothing.

A destination usually does not exist yet, and its parent does. An
implementation MUST settle the parent by asking the volume and MUST settle
the final component by asking that directory to demonstrate its own rule,
creating a name it owns and looking for the other spelling of it. It MUST
NOT create either destination to find out and MUST leave nothing behind.

Two questions stay outside DL-R31 (VISION.md L623 decides both alike: no
rule is read off the host's name and no case is folded off the volume's
rule). Containment, whether a resolved path stays under the store root, is
lexical (DL-S8): a resolved destination is the root joined to a relative
path, so it carries the root's own spelling, both sides compare exactly, and
neither may exist. A destination key, the string a record id is derived from
before any record exists, is the deepest existing folder's final path, with
links, junctions and 8.3 aliases resolved by the volume, and the names still
to be created below it, compared as the file system compares names
(`abstraction-identity` `PlaceKey`); an implementation that keys on one MUST
first scan by DL-R31, and the key is then a race window.

**[DL-R36] A job-service download's result document is the downloaded
bytes.** The download service MUST assign every job-service download's
destination to its own result document, a location the runtime owns and
the caller never names. `ReadResult` (`abstraction-job/CONTRACT.md` JOB-A11)
reads that document in chunks once the job is complete.

**[DL-R37] A result document and a partial are `tmp`.** A job's result
document MUST be of the `tmp` storage class, kept at least the declared
`result_retention_ms` (JOB-A11). A job's partial, `work/<id>` or
`<final>.part`, MUST be of the `tmp` class under its job: its lifetime MUST
be the job record's, from submission until the job reaches a terminal state
and is collected, and it MUST NOT end when the job's lease lapses, because
DL-R35 adopts a stopped job after its lease lapses and resumes from that
partial. Abandoning a job removes its partial. A caller-named destination
belongs to the user and carries no class of this runtime's. The classes are
`abstraction-storage/CONTRACT.md` STO-T1, and STO-T2 asks every module to
state the class of each kind it keeps (`research/storage-classes/DECISION.md`
§3, §8, D6; `research/storage-classes/REVIEW.md` finding 2). The explicit
service-owned collection pass adds the declared result retention and configured
temporary grace, retains aliased or unobserved link counts, and excludes migrated
and delegated destinations. The runtime runs this pass ten minutes after it
starts and then once a day. Each pass reads `tmp_max_retention` again and uses
it as the temporary grace, raised to at least one day; a pass whose setting
cannot be read removes nothing. An output is collected only after `LinkResult`
gave it another name (JOB-A17), and only once no other name is left, for example
after the person removed the staged model file that shared it. An output no
caller linked stays, and so does a linked result whose other name exists. A
visible complete result found with another name and no recorded link, as
`LinkResult` left them before it recorded links, gains the record in that pass.
Each removal writes one `abstraction.storage/retention.removed` log record.

The runtime's `download-provider.json` is provider-binding `data`: it retains
the selected implementation, the built-in `native` provider, beside the managed job
store. It survives process restarts and is retained with that store. A changed
binding is refused at startup so existing accepted jobs keep their provider. A
0.8 store bound to the removed job-folder backend (`nas`) is kept aside whole
at the first 0.9.0 start; its unfinished downloads are resubmitted to the
built-in provider under their original caller binding and idempotency key,
and one record, `download-migration.json` beside the store, states the count
moved (architect ruling 2026-11-23, B4).

## [Intent](https://openabstractions.github.io/reference.html#concept-job.intent)

**[DL-R25] What somebody asked for is honoured.** The runner MUST check the
job's `intent` (`abstraction-job/CONTRACT.md`) before any byte moves, on
adoption, and again at every checkpoint, and MUST converge on it. An owner
that dies between a pause being asked for and the pause being carried out
leaves the record `running` under a lapsed lease, and a sweep offers that
record back precisely so the next owner can finish what the last one
started. Honouring without sweeping makes such a record unreachable
forever; sweeping without honouring restarts a download seconds after a
person stopped it.

**[DL-R26] `cancel` writes `cancelled`.** The runner MUST end a job whose
intent is `cancel` in state `cancelled`.

**[DL-R27] `pause` lets the lease go.** The runner MUST release the lease of
a job whose intent is `pause`, so the record reads `pending` and nobody is
shown an owner that has stopped.

## Credentials

**[DL-R29] A credential is bound to hosts on the fetching machine.** The
runner MUST attach a named credential only to a request whose host is among
the hosts this machine binds to that name, and MUST end any other source
naming it *not now*, before a connection is opened. A record names a
credential (`attrs.credential=hf`), never a secret, and it also names the
host the request goes to. Anyone who can write the store can write both, so
a machine that resolved the name without asking where it was going would
send the owner's token to a server the record chose. The binding lives
beside the secret, on the machine (`ABSTRACTION_CRED_HF_HOSTS=huggingface.co`,
each entry covering its subdomains), and MUST NOT be read from the record
or the store. A credential with no binding reaches nobody. The job stays
adoptable: a machine that binds the name to that host runs the same record
unchanged. See [`deputy-credential`](testdata/scenarios/deputy-credential.txt)
and [`credential-bound`](testdata/scenarios/credential-bound.txt).

**[DL-K4] The service applies a named credential for the caller that
submitted the job.** In the download service a request's
`Source.credential` names a credential registered in the submitting account.
The request MUST require exactly one of
`abstraction.download/credentials@1` and `abstraction.download/credentials@2`.
`credentials@1` retains `abstraction.credentials/applier@1` and its original
exact authorization. Explicit `credentials@2` selects
`abstraction.credentials/applier@2` and scoped authorization for every named
credential in that request. Requiring both MUST be refused `invalid` before
journaling. A provider MUST advertise `credentials@1` only with its original
applier and `credentials@2` only with a configured scoped checker, applier and
typed policy. Preparation MUST record the name and the
submitting caller's opaque scope in the source attributes; neither goes on
the wire. Scoped preparation MUST also record
`credential_route=abstraction.download/credentials@2` on every named source.
An absent route retains the original version. Unknown, malformed or mixed
source routes MUST be refused before any fetch or handoff.
For every request, redirect and resumed range, the executor MUST
ask its selected applier with consumer
`abstraction.download/http-execution@1`, MUST send the returned headers
once, and MUST keep them out of the record. An applier refusal MUST end the
attempt *no*, with message `credential:<outcome>:<name>` and cause
`credential`. The applier MUST decide each execution-time use without
raising a first-use question (abstraction-rights RIGHTS-R23); DL-K1
admission asks. A rule removed after admission refuses `not_permitted`,
which ends the attempt as above. An applier that cannot answer MUST leave the attempt *not
now*, with the same cause and the outcome `unavailable`. A service with no
applier MUST answer every such request `unavailable`. The environment
reader `EnvCredentials` is the library's own bridge and MUST NOT be
configured in the service.

The scoped route MUST obtain the authenticated subject from the receiving
job owner for the claimed operation and submitting scope. A source attribute
MUST NOT select another operation or supply caller authority. Missing subject
evidence or a missing scoped dependency MUST answer `unavailable`. Recovery
MUST reconstruct the same selected route from the journaled required
guarantees while its dependency is unavailable; it MUST never substitute the
original route. Accepted original requests retain their preparation and exact
authorization. A full GET sent after an unusable ranged response is a new request
and MUST recheck current authorization on either route.

**[DL-K1] Admission refuses a credential the caller may not apply.** Before
the job provider journals a submission naming a credential, the service
MUST ask the applier's `Check` for the submitting caller, consumer
`abstraction.download/http-execution@1`, the credential and each source host
(`abstraction-job/CONTRACT.md` JOB-A16). The outcome `not_permitted`, a
rights refusal, MUST refuse the submission `forbidden`, and any other
outcome except `applied` and `unavailable` MUST refuse it `invalid`, each
with reason `credential:<outcome>:<name>`; `unavailable` MUST refuse it
`unavailable` with `credential:unavailable:<name>`. Nothing is journaled or
sealed, and the same identity is admissible once the credential or its rule
changes. A credential revoked between admission and execution ends the
attempt as DL-K4 says.
The check MUST use the request's selected applier version. Scoped admission
MUST use the receiving boundary's authenticated subject, and an opaque scope
alone MUST return `unavailable`.

**[DL-K2] Each redirect host is its own use.** A redirect of a request that
carried an applied credential MUST drop that credential's headers and MUST
ask the applier again for a redirect target within the source's origin;
a redirect to another origin goes without the credential (DL-K5). The credential's own target
list decides: `target_refused` sends the redirected request without the
credential, `applied` sends the headers applied for that host, including on
a same-host redirect, and any other refusal ends the request as DL-K4 says.
Headers the request itself supplied MUST follow a redirect only to the
source host and its subdomains.

**[DL-K5] A named credential travels only over https, to one origin.** A
request, redirect or resumed range MUST carry an applied credential only to
an `https` URL, and only to the origin (scheme, host and port, the default
port written out) of the source it was applied for. Admission MUST refuse a
source that names a credential and is not `https` `invalid` with reason
`credential:insecure_transport:<name>`, before asking the applier. Execution
MUST end such a request *no* with the same outcome and cause `credential`,
and nothing is sent. A redirect to any other origin, an `http` hop included,
MUST drop the credential's headers and MUST NOT ask the applier, as curl does
without `--location-trusted`; DL-K2's re-application holds for a redirect
within the origin. The ruling is design B of
`decisions/RULINGS-2026-11-22-owner-designs.md`, rule 2.

**[DL-K3] Delegation carries the credential name, never its value.**
Delegated execution and remote job handoff MUST refuse `credentials@2` until
their explicit protocol preserves its authenticated subject and scoped
authorization semantics. They MUST NOT reinterpret it as `credentials@1`.
Delegated execution MUST refuse a request naming a credential unless a
configured delegate claims `abstraction.download/credentials@1`. The remote
job delegate submits the generated request with each source's credential
name to a remote OpenAbstractions job service over mutually authenticated
TLS, and the local caller scope, applied headers and secret bytes MUST NOT
cross. The remote service applies its own credential in the scope its host
maps from the verified client certificate, and its own rights decide. A
remote admission refusal `credential:<outcome>:<name>` MUST end the local
job with that reason unchanged and cause `credential`, and the local service
MUST fetch nothing itself. The remote result bytes are read back into the
local destination and verified there.

## Egress

The download service applies design B of the architect ruling of
2026-11-22 (`decisions/RULINGS-2026-11-22-owner-designs.md`) to every
download an application asks it for. Rule n of the ruling is DL-Gn:
DL-G1 schemes, DL-G2 credentials (stated as DL-K5), DL-G3 redirects, DL-G4
addresses, DL-G5 the local network, DL-G6 the person's refused hosts (stated
with DL-E8), DL-G7 the system proxy and DL-G8 refusals. The ruling, verbatim:

> **B. Download egress, as established downloaders do it. 0.8.1**
>
> The owner: "smart but not too smart … how would any normal downloader handle
> this".
>
> 1. **Schemes.**
>    - `https` is always allowed.
>    - `http` is allowed only when the request carries a SHA-256 digest
>      (integrity is then proven), as apt and package mirrors do.
>    - Every other scheme (`file`, `ftp`, `smb`, `data`) is refused.
> 2. **Credentials.**
>    - Sent only over https, and only to the exact origin (scheme, host and
>      port) the credential is bound to.
>    - Dropped on any redirect to another origin, as curl does without
>      `--location-trusted` and as browsers drop Authorization.
> 3. **Redirects.**
>    - At most 10.
>    - Every hop is re-checked against rules 1, 4 and 5.
>    - An https-to-http downgrade is refused unless the request carries a
>      digest. Credentials are already gone by rule 2.
> 4. **Addresses, checked at connect time on the address actually dialled.**
>    This is safe against DNS rebinding because the dialer checks the socket
>    address, not a name resolved earlier. Always refused:
>    - loopback (127.0.0.0/8, ::1);
>    - link-local (169.254.0.0/16, which includes cloud metadata, and
>      fe80::/10);
>    - unspecified, multicast and broadcast;
>    - IPv4-mapped and IPv4-compatible forms of any of these.
> 5. **LAN (private ranges).** 10/8, 172.16/12, 192.168/16, 100.64/10 and
>    fc00::/7 are refused for app-requested downloads by default. This matches
>    browsers' Private Network Access rule: public content can't reach the
>    person's network.
>    - The person's "allowed local hosts" list opens a named host, e.g. a NAS.
>    - OA's own NAS archive and paired-machine traffic are unaffected; they
>      don't go through app download jobs.
> 6. **The person's refused-host list** applies at every hop, to the host name
>    (subdomains included) and to its resolved addresses. Their allowed-hosts
>    list is the counterpart for the LAN.
> 7. **System proxy** is honoured. The proxy resolves names, so through a proxy
>    rules 1–3 and 6 apply by host name, and rule 4 by name only. This
>    limitation is documented.
> 8. **Refusals** name the rule: "Refused: address is on your local network".
>    These are security boundaries, so no fail-open.
>
> **The existing branches fit:**
>
> - `fix/download-credential-https` is rule 2. Extend it with same-origin
>   binding and stripping on redirect.
> - `fix/download-refused-hosts` is rule 6. Apply it per hop and to resolved
>   addresses.
>
> The allowed-local-hosts UI can follow in 0.9.0. Until then the list is a
> setting with a command-line edit.

**[DL-G1] Schemes.** The download service MUST allow `https` always and
`http` only for a request that carries a SHA-256 digest, and MUST refuse every
other scheme (`file`, `ftp`, `smb`, `data`).

**[DL-G2] Credentials.** A credential MUST travel only over https to the exact
origin it is bound to, and MUST be dropped on a redirect to another origin.
DL-K5 states this rule.

**[DL-G3] Redirects.** A download MUST follow at most 10 redirects, MUST check
every hop against DL-G1, DL-G4 and DL-G5, and MUST refuse an https-to-http
downgrade unless the request carries a digest.

**[DL-G4] Addresses.** The service MUST check the address it dials and MUST
refuse loopback, link-local, unspecified, multicast and broadcast addresses and
the IPv4-mapped and IPv4-compatible forms of each, whatever any list names.

**[DL-G5] The local network.** The service MUST refuse the private ranges 10/8,
172.16/12, 192.168/16, 100.64/10 and fc00::/7 for app-requested downloads
unless the person's allowed local hosts list names the host.

**[DL-G6] The person's refused hosts.** The refused-host list MUST apply at
every hop, to the host name with its subdomains and to each resolved address.
DL-E8 states how a refused host ends the attempt.

**[DL-G7] The system proxy.** The service MUST honour the system proxy. Through
a proxy DL-G1, DL-G2, DL-G3 and DL-G6 MUST apply by host name and DL-G4 by name
only, and the service MUST document that limitation.

**[DL-G8] Refusals.** A refusal MUST name the rule in plain words, such as
"Refused: address is on your local network", and MUST NOT fail open.

What the service does with it:

- Admission refuses a source whose scheme breaks DL-G1 `invalid`, and a
  request whose every source host a name rule refuses `unavailable`, each
  with the rule's plain reason, before anything is journaled.
- The HTTP fetcher checks the scheme of the source and of every redirect hop,
  and the name of every hop. The dial checks each address the name resolves
  to, on the address it connects to (`GuardedHTTP`). A refused attempt is
  *not now* with cause `refused`, and its message is the rule's reason.
- The allowed local hosts are `download/allowed-local.json` beside the
  refused list, a host name and a note each, matched by exact name. An entry
  opens only the local network ranges of DL-G5. Loopback and every other
  DL-G4 class stay refused whatever the list names. The architect's ruling on
  this branch, 2026-11-22, verbatim: "Loopback is where the person's
  unauthenticated local services live (ComfyUI's API, engine ports, other
  apps' localhost servers), the main SSRF target. A same-user-writable list
  entry shouldn't open it, and the product shouldn't carry a test-shaped
  exception." A test mirror listens on the machine's own local-network
  address and is named there.
- Through a proxy, the proxy resolves names: the address rules apply to a
  host written as an address or naming this computer, and the refused list
  to the name. This is DL-G7's limitation.
- `AllowLoopbackForTesting` lets a test binary reach loopback fixtures,
  http without a digest to a loopback host included. It does nothing outside
  a test binary (`testing.Testing`), and the runtime never calls it.

## Network cost

`request.thrift` `Request.constraints` states when the executing service
may move the bytes. Its one member, `network`, is `unmetered` or `any`.
Decided in `research/conditions/DECISION.md`.

**[DL-N1] No constraint is `any`.** An absent `constraints`, an absent
`network` and `network: any` MUST be one request to a provider, and each
MUST prepare the job it prepared before the member existed.

**[DL-N2] `unmetered` requires `abstraction.download/network-cost@1`.** A
request with `network: unmetered` MUST require the one entry of
`network_cost_guarantees`. A provider MUST advertise it only while it owns a
cost source for its platform: Network List Manager (`INetworkCostManager`)
on Windows, NetworkManager's `Metered` property on Linux,
`nw_path_monitor` on macOS. A provider without one leaves it out of its
offer, so resolution refuses a caller requiring it as unmet and admission
refuses a submission requiring it. Prepared jobs carry the constraint in
their spec as `constraints.network` and the guarantee in the record's
`requires`, so a runner without a cost source takes no fetcher for them
(DL-R24).

**[DL-N3] The executor waits while the path is metered.** The executor MUST
evaluate the constraint before each source open, before each range request,
and on every cost-change notice from the platform. It MUST wait on that
notice and MUST NOT re-read the cost on a timer. Metered is a path the
platform reports as costed: a metered or data-limited connection, roaming,
over its data limit, or constrained. A path the platform reports no cost
for, such as while nothing is connected, is `unknown`, and the transfer
proceeds and meets the network as it is.

**[DL-N4] A metered notice stops a transfer at the proven boundary.** On a
metered notice during a transfer, the runner MUST sync and checkpoint the
bytes already written as ranges and MUST release the lease; the attempt
stays accepted and `pending`. The runner MUST NOT open a source while the
path stays metered. On the notice that it is unmetered, the service adopts the job
again, and the transfer resumes from the checkpoint with one `Range`
request per remaining gap under DL-R1 to DL-V5.

**[DL-N5] A waiting attempt names what it waits for.** The runner MUST write
`extensions["abstraction.download/waiting@1"]` (`waiting_extensions`), a
JSON string holding one word, `<constraint>:<state>`. This version writes
`network:metered` and `network:unavailable` (DL-N8). The word is written in
the same run that then releases the lease, so an observer can briefly read
it on a job still `running`. The key MUST be removed when the transfer moves
again and when the job ends. Progress, the checkpoint, the failure payloads
and the accepted guarantees are unchanged by it, and a waiting attempt
records no failure. Observation reports the word beside the job's state.

**[DL-N6] Waiting belongs to the accepted attempt.** The caller exiting
MUST leave the attempt waiting. `CancelWork` while waiting MUST end it
`cancelled` with no source opened. A waiting attempt MUST hold no lease and
no awake lease. A moving one holds its execution lease and requests wake under
the authenticated job owner's existing rule. For an owner that is a runtime
image, the installation's awake rule stands for the runner's delegated acquire
of an admitted job, and for nothing else. The Resource Book owns that wake
lease; an absent or refused owner never becomes the runner's own wake grant.

**[DL-N7] Constraints are evaluated where the bytes move.** A delegated or
remote submission MUST carry `constraints` unchanged; the remote executor
evaluates its own network, and its `waiting@1` word MUST be relayed
verbatim. The submitting machine's network state MUST NOT be sent.

**[DL-N8] A cost source that has not answered holds constrained jobs, never
the store.** A service whose cost source cannot be opened when it starts,
such as a Linux runtime starting before NetworkManager answers, MUST reopen
its accepted jobs requiring `network-cost@1` (`abstraction-job/CONTRACT.md`
JOB-A15) and MUST ask for the source again with backoff. Until the source
answers, those jobs wait with the word `network:unavailable`, open no source
and record no failure, while other jobs proceed. The service MUST offer
`network-cost@1` to new submissions only while a source answers. On the
notice that the source answers, waiting jobs are evaluated under DL-N3: each
moves, or waits again with `network:metered`.

The same rule applies when an opened source stops answering. The runner MUST
stop active constrained transfers at a proven boundary and record
`network:unavailable`. It MUST withdraw the guarantee from new submissions
while the source reports unavailable. A Linux NetworkManager source observes
its bus-name owner; owner loss invalidates the last Metered value, and a new
owner's value is read before the source reports a cost again. An unreadable
replacement remains unavailable.

## The spec, exactly

The job module never looks inside a spec, so nothing underneath this module
can notice two implementations reading one differently. Each implementation
therefore ships a `specread` that prints the meaning it arrived at, and the
`spec-conformance.sh` maintainer check requires every registered
implementation's printout to be identical. This section is the whole of the
reading: a reader written against this page passes, and nothing here is
recoverable from the source.

### The fields

| field | meaning | absent |
|---|---|---|
| `artifact.digest` | `sha256:` + 64 lowercase hex | unknown, which matches nothing |
| `artifact.size` | bytes, decimal integer | `0`, meaning unknown |
| `sources[]` | where the bytes may be had, ordered | nothing to try |
| `sources[].scheme` | `https`, `file`, `smb`, … | — |
| `sources[].locator` | the address, in that scheme's own spelling | — |
| `sources[].priority` | integer, **lower is tried first**, may be negative | `0` |
| `sources[].attrs` | string→string, describes the source **to us** | empty |
| `sources[].headers` | string→string, sent **to the server** verbatim | empty |
| `sink.final` | the destination: where the bytes end up | — |
| `sink.partial` | where they accumulate first | the module invents one (DL-S16 to DL-S18) |
| `constraints.network` | `unmetered`: open sources only while the path is unmetered (DL-N3) | `any` |

`attrs` is an annotation bag in the sense OCI and Kubernetes use the word:
non-behavioural metadata, keyed by whoever wrote it, that this module
carries and does not act on. `attrs` and `headers` are two bags, and the
split is the contract: a key in `attrs` MUST NOT be sent to a server. When
they were one bag, a key nobody remembered to exclude went out as an HTTP
header, and no unit test in one language can see another language
classifying the same key differently, which is why the classification is
printed and compared.

**[DL-S1] Unknown keys are ignored, at every level.** A reader MUST ignore
a key it does not know, at every level of a spec. A spec is opaque payload
the module above extends, and a reader that refuses `group_id` cannot carry
a record ComfyUI wrote. The job record refuses an unknown field; that
difference is listed under [Divergences](#divergences).

**[DL-S2] A digest is read as its hex.** A reader MUST strip `sha256:` and
`sha256-` (how Ollama names its blobs), MUST fold case down and MUST trim
surrounding space.

**[DL-S3] An unreadable digest is empty.** Anything that is not exactly 64
hex characters after DL-S2 MUST read as empty, and an empty digest MUST NOT
compare equal to another.

**[DL-S24] A locator is compared byte for byte.** Two locators MUST be the
same source exactly when their bytes are the same. Splitting one source
into two costs at worst a second attempt at the same bytes, which DL-R28
catches by digest before the network is touched. Merging two locators that
name different resources fetches the wrong file, and a normalisation ladder
can only merge.

**[DL-S4] A path is absolute if it is absolute under either convention.** A
leading `/` or `\`, or an `X:` drive letter, MUST make a path absolute.
Absolute paths MUST be kept byte for byte as given; relative ones are
printed with forward slashes.

**[DL-S5] An absolute destination is honoured only where its convention
holds.** Windows spells one with a drive letter or a leading `\`, POSIX
with a leading `/`, and a machine MUST refuse the other. A foreign path
used as a destination is dangerous: `open("D:\models\x.gguf", O_CREAT)` on
Linux succeeds and makes a file of that literal name in the working
directory, with a `.part` beside it, and the runner creates the parent
first, so `/mnt/models` on Windows lands on whatever drive the process was
on.

**[DL-S6] A record carrying such a path stays valid.** It is correct on the
machine that wrote it, and a reader MUST NOT treat it as invalid.

**[DL-S7] The machine about to write decides.** The refusal of DL-S5 MUST be
made by the machine about to do the writing and MUST NOT be made at
submission. A record meant to be adopted by another machine names a
relative destination, the only portable form.

**[DL-S8] A relative destination that resolves outside the store root is
refused.** A reader MUST resolve first and ask where the answer landed;
containment is measured from the root, so one `..` climbs out of it wherever
it sits. Scanning the input for `..` fires on the contained `a/../b`. A
backslash in a relative path is a separator: `..\..\Startup\evil.bat` is a
climb, because a backslash cannot legally be in a Windows file name. The
resolved path is the root joined to the relative path, so it is compared
with the root exactly, folding no case on any host (VISION.md L623; DL-R31).
That lexical check is the backstop. When the root exists on a local drive,
the filesystem also decides (`abstraction-identity` `Within`, which
resolves the deepest existing folder above the path): a folder inside the
root that is a junction or link to a folder outside it carries the path out,
and the destination MUST be refused. A root that does not exist, or that is
not on a local drive, leaves the lexical check to decide; any other failure
to answer MUST refuse. A link made inside the root after this check and
before the write is outside this rule.

**[DL-S9] A relative destination that names the store's own layout is
refused.** A final of `jobs/<id>.json` overwrites a job record and a final
of `work/<other>` overwrites another job's partial, and both are contained
by DL-S8. The reserved set is the file store implementation's layout,
asked of the job module (`job.Reserved`) and never spelled here, plus the
names the removed runner program used. Measured from the store root, with
`.` and `..` resolved first:

| reserved | who owns it |
|---|---|
| `jobs`, and anything under it | the record, its claim tokens, its temporaries |
| `work`, and anything under it except `work/<this job's id>` | another job's scratch |
| `supervisor.json`, `supervisor.json.tmp`, `supervisor.sock` at the root | the heartbeat and bus of the runner program removed in 0.1.8; a store written by an earlier release may hold them |

**[DL-S10] A job's own `work/<id>` is free to it.** `work/<id>` and
everything below it MUST NOT be reserved against job `<id>`; that is where
its own partial goes.

**[DL-S11] Asked for no job, all of `work/` is reserved.** A reservation
asked on behalf of no job (an empty id, which is what a caller has before
an id exists) MUST reserve the whole of `work/`.

**[DL-S12] The reserved comparison folds case and trims, on every
platform.** It MUST fold case and trim a trailing dot or space from every
segment on every host. `Jobs/x.json` and `jobs./x.json` both open `jobs/`
on NTFS, and a record refused by Windows and accepted by Linux would mean
the refusal depends on who looked. Containment (DL-S8) folds no case: both
of its sides carry the root's spelling (DL-R31). This comparison is against
names the contract fixed.

**[DL-S13] A segment of only dots and spaces is left alone.** Such a segment
MUST be compared as written: it is a real name on POSIX and not one Windows
will open.

**[DL-S14] Absolute paths are outside the reserved comparison.** An absolute
path MUST NOT be compared against the reserved set. It is never joined onto
the root, so it names the store's contents only by a coincidence no lexical
rule could see.

DL-S8 to DL-S14 are lexical and claim nothing more. A symlink or a junction
inside the root that points at `jobs/` defeats them, and nothing here
resolves a path at the moment of the write.

### What `specread` prints

`specread <spec.json>` writes to **stdout**, in this order, one
`key=value` per line, and exits `0`:

```
digest=sha256:2fc237e65e1f963310e9c961d8e71e932734a72f90e3216a972d83edd1feb756
size=328597408
final=models/model.gguf
partial=work/abc
final_refusal=
partial_refusal=
source0=https|https://example.invalid/model.gguf
source0.attrs=credential=hf,store=ollama
source0.headers=X-Repo=openabstractions
```

- The first six keys are always present, in that order, even when empty.
- Then three lines per source, `source0` … `sourceN`, indexed from `0` in
  the order the sources would be tried.
- `sourceN=` is `scheme`, one `|`, `locator`.
- `digest` is the normalised form, `sha256:<hex>`, or empty.
- `final` and `partial` are the portable form of `sink.final` and
  `sink.partial`.
- `*_refusal` is empty when the path is acceptable. Otherwise it is the
  refusal text, and the path in it is quoted **as the spec spells it**,
  before the portable form is taken.
- A map prints as `k=v` pairs joined by `,`, keys sorted ascending by byte
  value, an empty map as the empty string. Values are raw, and a value
  containing `,` or `=` is out of contract.

**[DL-S15] Sources are tried in stable ascending priority.** The order MUST
be a stable sort on ascending `priority`, so equal priorities keep the order
the spec gave them. That order is behaviour: a local copy at `-100` is what
turns a download into a copy.

OA orders only the requests it builds itself (DL-R56); an app's order is
kept. A request OA builds for a file it can fetch with a credential lists the
same locator without the credential first and with it second: the
credential is applied only after the anonymous request answers 401 or 403,
and a public file lands open (DL-R54). The model service's resolved requests
keep one credential name on every source (abstraction-model MODEL-C1).

Every line ends in LF, including the last, and no CR appears anywhere. The
record pins this too, for the same reason: a CRLF build disagrees with every
other implementation about every line at once, and the diff shows nothing.
On Windows, Python needs `sys.stdout.reconfigure(newline="\n")` and C++ needs
the stream opened in binary mode; Go is already right.

`specread --partial <final> <id>` prints exactly one line and exits `0`:

```
partial=work/1757000000000-deadbeef
```

The partial name is the one field a caller may leave out, so the module
invents it, and a successor in another language finds a predecessor's bytes
only by inventing the same name.

**[DL-S16] A relative final's partial is `work/<id>`.** A `final` that is
relative under both conventions MUST give `work/<id>`, in the store's own
work directory, because the record must not name the machine that submitted
it.

**[DL-S17] Any other final's partial is `<final>.part`.** Any other `final`
MUST give `<final>.part`, beside the artifact. Delivery across volumes is a
copy, and a copy into the final name leaves a truncated file under the name
an application reads as an installed model.

**[DL-S18] An empty final counts as relative.** An empty `final` MUST give
`work/<id>`.

`specread --portable <path>` prints exactly one line and exits `0`:

```
portable=C:/Users/r/.cache/huggingface/hub/models--o--r/snapshots/41ba88db/x.gguf
```

**[DL-S20] A path in a record has one separator, `/`.** Every backslash MUST
become a forward slash, whatever wrote the path and whether it is relative or
absolute. A drive letter and a UNC root say Windows on their own, and Windows
accepts either separator in every path it is handed. Two spellings of one
destination do not compare equal, so a store holding both would fetch the
artifact twice.

**[DL-S21] A path rooted at a single `/` is returned byte for byte.** A
backslash is a legal character in a POSIX file name, and rewriting one would
name a different file.

**[DL-S22] A UNC root comes out as `//server/share`.** It is still an
absolute Windows path to `--foreign`.

**[DL-S23] The rewrite is stable.** A path already in this form MUST come
back unchanged. Comparing two paths is a wider normalisation (`.` and `..`
resolved, case folded where the filesystem folds it) applied to both sides at
the moment of the comparison, because records written before DL-S20 are on
disk and keep resolving.

`specread --reserved <owner-id> <path>` prints exactly one line and exits
`0`:

```
reserved=download: sink path is reserved by the store: jobs/1757000000001-cafebabe.json
```

It is empty when the path is free space. The owner id is an argument
because the answer depends on it: `work/<owner>` is the one reserved path
that job may write (DL-S10). A spec file names no job, which is why this is
an argument and not a fixture.

`specread --foreign <path>` prints exactly one line and exits `0`:

```
foreign=download: sink path names another platform's filesystem: /mnt/models/x.gguf
```

It is empty when this machine may write the path. This is the only line
whose answer depends on the host. The harness compares every implementation
running on the same host, and it requires that at least one of a
Windows-shaped and a POSIX-shaped absolute path is refused, so the check
cannot pass because nothing is ever refused.

### Refusing, and where a refusal goes

A contract refusal is a value: `final_refusal` and `partial_refusal`,
printed on stdout with exit status `0`. Its wording is part of the
comparison, because every implementation must refuse the same records for
the same stated reason, or a record one of them will not touch is quietly
acted on by another. This is the whole catalogue:

| when | exactly |
|---|---|
| a relative destination resolves outside the store root (DL-S8) | `download: sink path escapes the store root: <path as spelled in the spec>` |
| a relative destination names the store's own layout (DL-S9) | `download: sink path is reserved by the store: <path as spelled in the spec>` |
| an absolute destination is written in the other platform's convention (DL-S5) | `download: sink path names another platform's filesystem: <path as spelled in the spec>` |

The first two judge the record and are the same on every host, so they are
checked at submission and again by the machine that writes. The third
judges this machine and is checked only by the one about to write (DL-S7).

A tool failure belongs to the implementation. A missing file, bytes that
are not JSON, or wrong arguments go to **stderr**, with a non-zero exit
status, in whatever wording the implementation chooses. The harness reads
stdout only and requires exit `0`, so it can never mistake one for the
other.

### Whether a document is readable at all

**[DL-S19] Strictness is a cross-language decision.** Whether a spec is
readable at all MUST be decided identically by every implementation. A spec
one implementation reads and another refuses is a record the first writes
and the second cannot open, and the job stops at whichever host picks it
up. This holds when the strict reader is the safer one: refusing a
repeated key in one implementation of three converts a parser differential
into an availability split, after the record is already written.

**[DL-S25] A reader that builds a tree of a spec refuses nesting deeper
than 1000 levels.** Depth counts each object and array opened, the
document's own value being level 1, and an empty container counts like any
other. A reader that builds a document tree, whether a DOM parser or a
recursion whose stack grows with depth, MUST refuse at the first container
that would open level 1001, with a typed refusal and never a crash. It MUST
count explicitly and give the same outcome on every host, interpreter
version and toolchain, whatever its language's parser or recursion limit
would allow. A streaming reader with constant per-level stack and memory is
not bound by that number. A spec needs four levels. Inside a job record the
record's own lower limit applies (`abstraction-job/CONTRACT.md` JOB-J8, 64
levels).

`specread --echo <spec.json>` prints exactly one line and exits `0`:

```
echo={"artifact":{"digest":"sha256:…","size":1},"sources":[…],"sink":{…}}
```

It is the spec as this implementation would **carry** it inside a record,
compact. Go holds a spec as raw bytes; an implementation that holds it
parsed and re-emits it can respell a number or apply an escape policy on
the way through, and every reader downstream then sees changed bytes.
Whitespace is the record writer's choice and is compacted away here;
escapes and number spellings are compared.

The inputs in `testdata/verdicts/` are a corpus that only grows: any input
that has ever produced a disagreement stays in it, so a new implementation
meets every divergence closed before. `specread` with that corpus is
protobuf's `conformance_test_runner`: hand one payload to every
implementation, compare what each says it means, and never delete a case.
CommonMark's spec tests, `sqllogictest` and Wycheproof are the same
instrument aimed at a grammar, a query language and a crypto library.

A further implementation joins the comparison with one line, which need not
live in this repository:

```bash
SPECREAD_EXTRA='node=node /path/to/specread.js' bash scripts/spec-conformance.sh
```

One `name=command` per line registers several.

## The sweep and the drop folder

`Fetcher` and `Delegator` both run only when something calls them. A
delegated transfer that finishes while no application is open waits: BITS
releases the file only when someone calls `Complete()`, and nothing verifies
the digest until someone asks. The sweep closes that gap. It moves no bytes
itself: it reconciles delegated jobs, finalises and verifies the finished
ones, and adopts orphans. Reconcile runs before adopt, so the orphan pass
never picks up a job a delegate has already completed. The installed
runtime runs the sweep (`serve.Pass`) inside its download service whenever
its job store changes. The separate runner program that swept the earlier
job store, `jobd`, was removed in 0.1.8;
[HISTORY.md](HISTORY.md#the-sweep-before-jobd-was-removed) keeps its account
and the proof it gave.

### `wanted/`

A person with a share and no toolchain has a folder, so a sweep can watch
one: a text file put in `wanted/` inside the store is a request, and the
folder answers it by renaming the file. `download.Wanted` implements the
rules below, and the [`wanted`](testdata/scenarios/wanted.txt) scenario
judges them. No shipped program has watched `wanted/` since 0.1.8.

```
https://huggingface.co/HuggingFaceTB/SmolLM2-135M-Instruct-GGUF/resolve/main/smollm2-135m-instruct-q8_0.gguf
https://example.com/big.iso sha256:2fc237e6…feb756 isos/
```

One download per line: the URL, then in either order an optional
`sha256:<hex>` and an optional destination. The destination is relative to
the store; absent, it is `files/<the name in the URL>`; ending in `/`, it is
a directory and the name comes from the URL. A line beginning `#` is
ignored.

**[DL-W1] The line form is a convenience over the spec.** A file that begins
`{` MUST be read as a spec exactly as this page spells it, and a line MUST
mean the spec it abbreviates; the line form MUST NOT become a second
grammar.

What the folder shows is the whole interface:

| the file is | meaning |
|---|---|
| `x.txt` | waiting: nothing has looked, so no runner is watching or it has not swept yet |
| `x.txt.accepted` | taken; inside, the job ids, where each lands, and progress on every sweep |
| `x.txt.done` | every job delivered; inside, the path, the size, and the digest if one was verified |
| `x.txt.failed` | a job ended without delivering; inside, why |
| `x.txt.refused` | a request the runner will not act on; inside, which line and why |

**[DL-W2] A refused request is answered in place and its own text is
kept.** The answer MUST be appended as `#` lines, so renaming
`x.txt.refused` back to `x.txt` after fixing it is how to try again. A file
over 64 KiB MUST be renamed and left unread.

**[DL-W3] Only `http` and `https` are fetched for a dropped request.** The
folder is a wider door than a record, because anyone who can write to the
share can use it, so it accepts less. A dropped request MUST name an `http`
or `https` source; a `file:` source would copy the runner's own disk onto
the share. The destination MUST be inside the store, contained, outside the
store's own layout and outside the drop folder itself. A dropped request
MUST NOT carry a header or a credential name: a credential is resolved on
the fetching machine, and a request from a share could point it at any
host. Which hosts the runner opens a connection to at all is the `Reach`
interface's answer (DL-E8). Every refusal MUST be a line in the file, never
a crash and never silence.

**[DL-W4] A request is `.done` once every job it named has delivered.** Once
one of its jobs has ended without delivering, it MUST become `.failed`.
Until then it is `.accepted`, and its last lines are each job's state. The
runner takes delivery on the person's behalf, because nobody else will.

A hot folder is the oldest integration there is: printers, media encoders
and mail transfer agents take work this way, because a file is the one
thing every person and every program can write.

### The delegate channel

A `Delegator` hands a job to something that will still be working after this
process exits: BITS on Windows, or another runtime's job service reached as a
remote delegate. The job-folder `nas` delegate, which wrote records into a
store both machines opened, was removed in 0.9.0 (architect ruling
2026-11-23, B2). A NAS holds the download archive (DL-R44), and a NAS that
should run downloads itself is a paired runtime.

Obligations the implementation places on a delegate that no id states yet
are listed under [Not built](#not-built).

## Outcomes

A failed transfer ends one of two ways. This is **retry classification**,
as old as SMTP: RFC 5321 §4.2.1's `4yz` transient against `5yz` permanent,
BITS' `BG_JOB_STATE_TRANSIENT_ERROR` against `BG_JOB_STATE_ERROR`, Go's
`net.Error.Temporary()`, a soft bounce against a hard one. *Not now* and
*no* are those two words.

| ending | what it means | what the record does |
|---|---|---|
| **not now** | a dropped connection, a full disk, a NAS that rebooted | keeps its error, the lease lapses, the next runner resumes from the last proven byte (DL-E1) |
| **no** | the request as written can never work | `failed`, and nothing tries it again (DL-E2) |

**[DL-E1] *Not now* keeps the job adoptable.** A *not now* failure MUST keep
its error on the record and let the lease lapse, and the next runner MUST
resume from the last proven byte.

**[DL-E2] *No* ends the job `failed`.** A *no* failure MUST end the record
`failed`, and nothing MUST try it again. A `404` classed as *not now* is
re-fetched on every sweep forever and nothing waiting on the record can
stop waiting; a dropped connection classed as *no* throws away the case
this project exists for.

**[DL-E3] The class is attached where the error is defined.** An
implementation MUST attach the class to each error where that error is
defined and MUST NOT keep a list. A list is a second place to update, and
two lists in two languages disagreed by a row for as long as both existed.
Go marks a sentinel by constructing it with `forever`; a further
implementation uses whatever its language already has for "this error is
one of these": an enum tag, a marker trait, a field.

**[DL-E4] What is *no*.** The following MUST be *no*: the source refused;
nothing registered can serve the job's sources; the destination escapes
the store root; the destination names the store's own layout; the job
module says the record is invalid.

**[DL-E5] Everything else is *not now*.** Every other failure MUST be *not
now*, including a destination written in the other platform's convention:
that path is unusable here and usable on the machine whose convention it is.

Over HTTP, **the source refused** is exactly these statuses:

```
400 401 402 403 404 405 406 410 414 451
```

**[DL-E6] The refusal statuses are listed, never ranged.** A 4xx outside
that list MUST be *not now*. This departs from RFC 9110 §15 (see
[Divergences](#divergences); the measurement is in
[HISTORY.md](HISTORY.md#dl-e6)). `401` is on the list because a gated
repository answers it until a person adds a token, and adding a token is a
new request; `400` is there because a signature that has expired is not
fixed by asking again. [`wire-refusal-status`](testdata/scenarios/wire-refusal-status.txt)
and [`wire-notnow-status`](testdata/scenarios/wire-notnow-status.txt)
compare each implementation's classification of a status against the
others'.

**[DL-E7] `416` and `412` restart cleanly.** They say the resume offset or
the file version is wrong, and the runner MUST restart the transfer from
zero. `408`, `425` and `429` say try later; `409` and `423` are somebody
else's lock; all five are *not now*.

**[DL-E8] A host this machine will not reach is *not now*.** Before a source
is handed to a fetcher, at the same last moment a credential is resolved,
the runner MUST ask its `Reach` interface about the host the source would
open a connection to, and MUST record a refusal with the reason the policy
gave, so an application can show it in its own words. The job stays
adoptable: the refusal is this machine's policy, and the same record runs
unchanged on a machine that may reach the host, or here once a person turns
it back on. What implements `Reach` is the machine's choice: `Discover`
wires the hosts a person switched off, kept in `download/refused.json` under
the user settings directory; a bare runner reaches everything.
The download service asks the same list of the account it runs as at every
hop: by host name, subdomains included, before every connection, redirect
and resumed range, and by each address the name resolves to, checked on the
address the connection dials. Through a proxy the proxy resolves names, and
the list applies by name only. Its admission MUST refuse a request whose
every source host the list refuses `unavailable`, with the reason this rule
records, before anything is journaled; a request with one reachable source
is admitted and the refused sources are skipped. A refused attempt reports
cause `refused` and names the reason. The ruling is design B of
`decisions/RULINGS-2026-11-22-owner-designs.md`, rule 6.

**[DL-E14] The class reaches the caller.** A record MUST carry the reason an
attempt ended and its class, and the error an application receives when it
waits on that job MUST carry the class too. Rebuilding the error from the
record's sentence alone destroys the class one call before the caller sees
it, and the caller can branch on *not now* against *no* only through the
API. A reader that cannot read the class sees an unclassed failure and MUST
treat it as *not now*, the safe half.

**[DL-E16] The class crosses a process, a provider and a language in one
shape.** It MUST ride in `extensions["abstraction.download/failure@1"]`,
defined once in [download.thrift](download.thrift) as `error` and
`permanent`, with `permanent` written only when it is true, so a *not now*
is the shorter document. A valid payload establishes that a failure is
present even when its `error` text and the record's diagnostic are empty;
diagnostic text MUST NOT determine the presence or class of a failure. The
key is spelled as a content name because it is one: it appears in `content`
for exactly as long as the payload does, and a driver's `--models` roster
names it like any other name its implementation writes.

- **The key is the version.** An incompatible change to the payload MUST be
  a new key; this one is never edited, which is what lets the payload refuse
  a field it has never heard of.
- **An unreadable payload is an absent payload.** For an unknown field, a
  missing `error`, or a `permanent` that is not a boolean, the reader MUST
  fall back to the record's sentence, and the job is *not now*. A reader
  that kept the half it understood would be inventing the other half.
- **The payload and its declaration belong to the library.** An application
  asks a failed job what it means and is given a classed error; it MUST NOT
  add, remove or compare `extensions` or `content`. `content` is derived by
  the job module from what the record carries on every write, and extension
  keys are appended to it sorted, by the job page's rules.
- **Both modes, one meaning.** A store this process owns and a store it
  reaches over a socket carry the same record and MUST recover the same
  class. Service availability may change coordination and isolation and
  MUST NOT change what a failure means.

**[DL-E17] A typed cause rides under its own key.**
`extensions["abstraction.download/failure@2"]` carries the failure@1 shape
plus `cause`, a member of abstraction.job `FailureCause` other than
`result_lost`. `credential` is a named credential the service
could not apply, and the error carries `credential:<outcome>:<name>` with the
applier's outcome. An empty cause is unreported. Only a runner whose owner
opts in MUST write failure@2, always beside failure@1 in the same write, and
failure@1 MUST NOT carry `cause`. The class is failure@1's `permanent`, and a
cause MUST NOT decide it. A reader that knows only failure@1 keeps the class,
and records written without the opt-in are byte-identical to before. A
download service's execution profile MAY end failures beyond this module's
refusals when its own contract names them: `download-http-request-v1` ends
`digest_mismatch` and `oversize` as permanent, so its record is `failed` and
says permanent under both keys. An ending is a property of the bytes: a
digest a delegate's delivery fails ends the job exactly as one this process
fetched itself does, under the same profile.

**[DL-E18] A record written before the key keeps its meaning.** Such a
record carries a sentence and no class. It MUST load, its `error` MUST stay
intact, and it is *not now*, the answer every reader gave before the key
existed. A reader MUST NOT infer a class from the sentence, and MUST NOT
infer one from `state`: `failed` is where a *no* leaves a record (DL-E2), and
a record can also be `failed` because a person cancelled a doomed job by
hand.

**[DL-E15] An authority that is not a plain host name is *not now*.** A
plain host name is a non-empty run of `a-z 0-9 . - _ :` after folding, with
one trailing `.` dropped. A locator MUST be refused, as *not now*, when its
authority carries userinfo (empty or not), a byte above `0x7F`, a percent
escape, a backslash, a space or a control character, and when an `http` or
`https` locator names no host at all. The job stays adoptable: the same
record with the host spelled plainly runs here unchanged.

Where a locator's host decides something (whether a credential may be
attached, DL-R29; whether a host is reachable, DL-E8), the host MUST be the
one the transport will open, read by the parser the transport itself uses:
`net/url` in Go, the one implementation. It is folded to lower case
per RFC 3986 §3.2.2 and §6.2.2.1 and compared with the port and the brackets
of an IPv6 literal removed. A host is merged where a locator is split
(DL-S24), for the opposite reason: merging two spellings of one host can
only make a refusal list match more often and bind a credential to the
origin it was already going to, and splitting one host into two is what
lets a refusal be walked around. No IDNA table is carried, and an
internationalised name is refused: transports disagree on IDNA (Go's
applies it and dials the A-label), and the only table that could reconcile
them is a copy of Unicode that would go stale inside a shipped binary
([HISTORY.md](HISTORY.md#dl-e15) keeps the full account). An adopter
names the host in punycode; `xn--n3h.example` is accepted and was measured
identical to its dialled form. One authority is still read by hand,
`\\server\share`: it is no URI, and no URI parser accepts one.

### Exit status

A process boundary is the narrowest one this module crosses. The record
carries a class in a field; a delegate's failure crosses as
`Failure{error, permanent}`, because `errors.Is` does not survive JSON and a
sentence is not a class; and the same class reaches a shell as one byte, by
the numbers below. A command-line conformance corpus is written against
that byte.

**[DL-E9] The status is the class, never the cause.** A command MUST exit
with the number its class names. These are the three answers of
[`abstraction-job/SPEC.md` § 6](https://github.com/openabstractions/abstraction-job/blob/main/SPEC.md),
plus the two a command line needs.

| status | name | § 6 answer | what the caller should do |
|---|---|---|---|
| `0` | done | — | take the result |
| `1` | not now | unavailable | run the same command again, later |
| `2` | misuse | — | fix the command line; **nothing was attempted** |
| `3` | no | forbidden | change the request or stop; running it again is pointless |
| `4` | unknown | unknown | find out before deciding; the job may have happened |
| `130` | interrupted | — | `128 + SIGINT`, POSIX |

The cause goes to stderr, in the implementation's own wording, and a
caller that parses stderr to recover the cause is doing what this
vocabulary exists to stop. `curl` publishes about ninety-nine codes naming
causes and no class, so a caller must keep a table mapping them onto
retryable and permanent, a second place to update that drifts (DL-E3).
`0` and `2` are conceded: every shell reads `0` as success, and `2` is a
usage error in `wget`, in bash's builtins, and in this module's own
commands. `3` is `dlc`'s own, arrived at independently of the Go tool. `1`
is *not now* because the generic slot is what an unfamiliar failure gets
treated as, and a *not now* costs one more sweep where a *no* throws the
download away (DL-E6). `4` is *unknown* and MUST NOT be folded into `1`:
`ErrOutcomeUnknown` means a delegate may still hold the job, so retrying is
unsafe and giving up is wrong.
The `openabstractions` binary's one exit table, `RUN-E2` in
`serve/CONTRACT.md`, takes these numbers and adds `5` failed and `6` still
waiting.

**[DL-E10] The numbers are this module's, and `sysexits.h` maps onto
them.** BSD's taxonomy is the same: `EX_TEMPFAIL` (75) is *not now*,
`EX_UNAVAILABLE` (69) and `EX_NOPERM` (77) are shades of *no*, `EX_USAGE`
(64) is misuse. A command MUST use the numbers in DL-E9's table; see
[Divergences](#divergences).

**[DL-E11] The status is about this invocation.** A command MUST exit with
the class of its own run, whatever the jobs it observed ended as. A sweep
is one invocation over many records: when a record in the store has failed
permanently, the sweep succeeded, printed the problem and exits `0`. A
scheduled task reporting failure because one of a hundred records is a
`404` teaches an operator to ignore it.

**[DL-E12] A contract refusal stays a value.** `specread` MUST print
`final_refusal` on stdout and exit `0`: it judges a record, identically on
every host. The exit status judges one run of one program.

**[DL-E13] What a status byte cannot carry is said.** A full disk and a
rebooted NAS are both `1`: the class fits, the cause does not. A resumable
transfer that moved 39 of 40 GB and stopped is `1`, the same as one that
moved nothing; progress is in the record (`openabstractions jobs show`).
*Started, still running* has no code: `over_curl` has a fifth answer,
`working`, and `modelget get --background` exits `0` having delivered
nothing, where `0` means the job is in the store. A command that may exit
before the job is done MUST say so in its own help, and its `0` is a
different `0` from this vocabulary's.

## Bounds

| what | bound | rule |
|---|---|---|
| lease TTL before a killed runtime's job is adopted | 30 s plus one sweep | DL-R35 |
| requests open to one host at once | 6 | DL-R48 |
| an artifact fetched in adaptive segments | 256 MiB or more | DL-R55 |
| adaptive segments of one artifact | from 4, at most 16, six per host | DL-R55 |
| either half of a split range | at least 1 MiB | DL-R55 |
| jobs one runner runs at once | from 3, at most 8 | DL-R58 |
| records one `ListDownloads` call reads | 256, skipped units included | DL-O2 |
| raises kept before their records carry them | 4096 | DL-O3 |
| a download's rate is averaged over | its last 5 s of transfer | DL-R59 |
| transfer before an ETA appears | 3 s | DL-R59 |
| a large file's ETA error from its first 10% on | 15% | DL-R59 |
| the pool returns to 3 jobs | under 4 GiB above the disk's floor | DL-R58 |
| stopped streams' hash states one process keeps | 256 | DL-R2 |
| one app's `interactive` jobs, running or waiting | 4 | DL-R52 |
| submission extensions | 8, keys of 128 bytes, values of 1 KiB | DL-R52, abstraction-job JOB-A20 |
| a host's wait a request takes in place | 30 s | DL-R49 |
| a host's Retry-After | at most 24 h | DL-R49 |
| Retry-After holds kept across a restart | 256 | DL-R53 |
| source records kept across a restart | 256, each believed 1 h | DL-R56 |
| archive passed over for OA's own job | below 3/4 of its fastest source's rate | DL-R56 |
| a failing host's cooldown | up to 30 s, jittered | DL-R49 |
| retry backoff | uniform in 5 s to JOB-B2's bound | DL-R49 |
| spec nesting a tree-building reader accepts | 1000 levels | DL-S25 |
| nesting inside a job record | 64 levels (JOB-J8) | DL-S25 |
| a dropped request file that is read | at most 64 KiB | DL-W2 |
| a spec needs | 4 levels | DL-S25 |
| resume and range offsets | 64-bit (`int64`) | DL-R1 |

Implementations and what each claims:

| implementation | shape | schemes | resume | survives process exit | status |
|---|---|---|---|---|---|
| `HTTP` | Fetcher | `http`, `https` | yes, `Range` | **no** | working; the runtime runs it |
| `File` | Fetcher | `file`, `smb` | yes, seek | **no** | in the Go package; the runtime does not run it |
| `bits` | Delegator | `http`, `https`, `smb` | yes | **yes** | in the Go package, 12 tests against real BITS; the runtime does not run it |

A caller asks for bytes, and the runner offers the job to whatever is
registered and capable (DL-R24, DL-R33); registration comes from
configuration. BITS outranks in-process because it survives this process
exiting. No argument anywhere names a hop.

## Divergences

- **DL-R1 to DL-R14, the range arithmetic.** A checkpoint's proven ranges
  are half-open; an HTTP byte range is inclusive at both ends (RFC 9110
  §14.1.2). `[40, 48)` goes out as `bytes=40-47`, and `bytes 40-47/64`
  comes back as `[40, 48)`. The divergence and its cost are declared in
  [`abstraction-job/CONTRACT.md`](https://github.com/openabstractions/abstraction-job/blob/main/CONTRACT.md).
- **DL-E6.** RFC 9110 §15 requires a client meeting an unrecognised status
  code to treat it as the `x00` of its class, so an unknown 4xx would behave
  as `400`, which is on the refusal list. This module treats it as *not
  now*. An unfamiliar 4xx in front of a large file is far more often an
  intermediary than an origin refusing the artifact (`499` is nginx closing
  on its own client, `440` an IIS session timing out), and a *no* throws the
  download away where a *not now* costs one more sweep.
- **DL-E10.** `sysexits.h` numbers 64 to 78 are refused: they collide with
  nothing and communicate nothing, `2` for misuse already shipped in two of
  this module's commands, and sysexits' own manual page has disclaimed
  universal use for thirty years. The distinctions are taken; the numbers
  are this module's.
- **DL-E15.** RFC 3986 §3.2.1 permits userinfo, and WHATWG URL repairs an
  authority where this module refuses it. Measured over 56 locators against
  three parsers and the address each transport dialled, 22 rows had at
  least two answers: `https://hf.co\@evil.com/x` is `hf.co` to a
  hand-written scan and `evil.com` to `WinHttpCrackUrl`, so a credential
  bound to `hf.co` was attached to a request whose socket opened elsewhere.
  WHATWG URL's repairs are what make it unsafe here: `urllib.parse` deletes
  tabs and newlines from an authority before reading it, so
  `hf.co<TAB>.evil.com` becomes a plain host that appears nowhere in the
  locator. The full account is in [HISTORY.md](HISTORY.md#dl-e15).
- **DL-S24.** RFC 3986 §6 defines URI equivalence as a ladder of
  normalisations and WHATWG URL defines a serialisation; this module climbs
  neither for a locator until an adopter shows the case that needs it.
- **DL-S1.** A spec ignores an unknown key; the job record
  ([abstraction-job's contract](https://github.com/openabstractions/abstraction-job/blob/main/CONTRACT.md))
  refuses one. The record is a contract every language shares, and a spec
  is opaque payload the module above extends.
- **DL-R22, DL-R23: authority is designation.** Local IPC is normally
  secured by what the platform says about the other end of a socket
  (`SO_PEERCRED`, the validated code of a macOS XPC request,
  `GetNamedPipeClientProcessId`; a macOS `AF_UNIX` caller is proven to
  `pid` at most, ruling 11 of `decisions/RULINGS-2026-11-24-backlog-batch.md`), and this module asks for all of them
  through `abstraction-identity`. Their answer MAY refuse a caller and MUST
  NOT authorise one, because what a platform says about the other end of a
  local socket can name the wrong process. What carries rights is a
  designation, the job id: holding one lets a process work that job and
  nothing else, and the store gives it exactly one path it may write, its
  own `work/<id>`. This is designation in Dennis and Van Horn's 1966 sense;
  the failure it avoids is the confused deputy (Hardy, 1988), the same shape
  `job.Reserved` guards against in a filesystem. The macOS measurement
  behind it is in [HISTORY.md](HISTORY.md#authority-is-designation); the
  Linux and Windows equivalents were not probed, and the divergence applies
  on all three.

## Not built

- **The remote form.** An application reaching this service on another
  machine's runtime has no binding; the delegate channel between runtimes is
  no application-facing service. When it is built, a remote receiver MUST
  refuse every request that needs a person with the outcome `forbidden`
  (the submission refusal of DL-K1) and the reason "no person reachable on
  this runtime", until remote questions exist. A forwarded
  caller is the forwarding runtime's certificate subject; the agent behind
  it is an unverified label.

- **DL-R37's placement and low-space trigger.** The runtime schedules the
  pass daily. It places no `tmp/` directory and has no low-space trigger
  (`research/storage-classes/DECISION.md` §4, §8). Caller-named destinations,
  migrated work and delegated/NAS storage remain outside this collector.
- **The destination at the wire.** Prose says destination; the spec
  document, the Go type `Sink` and the refusal texts keep `sink` until the
  release [Reading this page](#reading-this-page)'s table names.
  `request.thrift` carries no destination field today: the service owns
  result allocation (DL-R36).
- **DL-E9 in every command.** `openabstractions download` exits with the
  binary's one table, the runtime's `RUN-E2` (`serve/CONTRACT.md`), which
  takes DL-E9's numbers and adds `5` failed and `6` still waiting. `modelget`
  speaks DL-E9's table as of 2026-09-08. The example `dlc`
  (`abstraction-download-over-curl/example/dlc.cpp`) still exits `1` for
  every non-delivered answer; its `3` for `list` and `watch` is already
  right. `jobd` and `jobctl` spoke the table until they were removed in
  0.1.8, and `dl`, removed with them, never distinguished `1` from `3`.
- **Delegate obligations no id states yet.** The implementation places these
  on a delegate, and a second implementer meets them here:
  - The delegate is a `job` file store implementation at the same root,
    holding byte 0 of `<id>.json.lock` for every write and staging through a
    temporary file it renames. A delegate that locks differently passes its
    own tests and loses updates against this one;
    `abstraction-cas/README.md` § *What a fourth implementation must do* is
    the agreement.
  - `transferred` is the delegate's last state. The requester writes
    `complete` when it has taken delivery; a delegate that acknowledges its
    own job removes the state that says finished and not yet collected.
  - `spec.request` must survive on the remote record. It is absent from
    [The fields](#the-fields), and a reader that dropped it would make a
    lost handoff unrecoverable.
  - `requires` stays off the remote record, so the delegate's own placement
    constraints are its machine's and not the submitter's (DL-R24).
  - Abandoning removes files inside the delegate's store: the job's own
    partial, and the final when no other unfinished record names it. No rule
    above says a requester may delete there.
  - `wanted/` is unreserved. `job.Reserved` covers `jobs/` and `work/`, and
    this module reserves `supervisor.json` and `supervisor.sock`; the drop
    folder is in neither list, so DL-R22 does not reach it.
  - A failure crosses with its class. The remote record carries it where
    DL-E16 says, the delegate's status report carries it beside the
    sentence, and the requester writes both onto the local record. A
    delegate that cannot tell the two endings apart reports *not now* and
    says so where it decides; reading a class out of the words is what
    DL-E14 forbids.
