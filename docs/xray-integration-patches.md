# Local patches for Xray native TUN integration

Audit date: 2026-11-02. Upstream reference: SagerNet/sing-tun
`611d83b7a57b4719be45581eb674942ff561de6c`, selected by sing-box
`v1.15.0-alpha.13`. The repository retains the upstream GPL-3.0-or-later license.

## Upstream-first maintenance policy

These fixes are temporary differences, not a design to preserve over official fixes.
Before merging/rebasing a newer SagerNet revision:

1. Inspect the affected upstream functions and any linked issue/PR. Compare ownership
   and failure behavior, not just line similarity or a commit subject.
2. Run the listed regressions against clean upstream **without our implementation
   patches**, carrying the tests separately where upstream lacks equivalent tests.
   A skipped privileged test does not establish that upstream fixed the problem.
3. When official code fixes the whole issue and the regression passes, prefer the
   official implementation and remove the corresponding local hunk/helper. Keep a
   regression if upstream does not already cover it. If only part is fixed, retain
   only the still-required difference; do not preserve an entire old patch with ours.
4. Mark the entry retired or partially resolved. Record the upstream commit/PR,
   new dependency baseline, removal commit, test platform and result. Do not erase
   the original entry. Never resolve a conflict mechanically in favor of our version.
5. Re-run Xray native integration tests and its default build as well as this
   library's platform tests. Update the pinned dependency and checksums together.

No upstream report/PR has been submitted by this work. A blank upstream-fix field
means not yet identified, not that upstream has declined or accepted a fix.

## Active fix ledger

### ST-FD-001 — Linux failed construction must close the os.File owner

- Status: active. Upstream fix: not yet identified.
- Location: `tun_linux.go`, `New`, configure-error cleanup.
- Original behavior: `os.NewFile` already owns tunFd, but configure failure closes
  only the raw number with unix.Close. Its surviving finalizer can later close an
  unrelated descriptor that reuses the same number.
- Local difference: close nativeTun.tunFile, invalidating its registered owner.
- Regression: `TestNativeTunOwnedConfigureFailureDoesNotCloseReusedDescriptor` in
  `tun_lifecycle_linux_test.go`; requires usable /dev/net/tun and CAP_NET_ADMIN.
- Retirement: official cleanup invalidates every os.File owner before descriptor
  reuse, with the regression passing without this local implementation.

### ST-FD-002 — deterministic Windows adapter cleanup on StartSession failure

- Status: active. Upstream fix: not yet identified.
- Location: `tun_windows.go`, `New`, adapter.StartSession error.
- Original behavior: the explicit adapter handle is left for its Go finalizer;
  cleanup timing is nondeterministic. This is not a demonstrated permanent leak.
- Local difference: close the acquired adapter before returning the session error.
- Validation: Windows test-binary compilation. Actual Wintun failure-path runtime
  verification is outstanding; compilation alone does not validate cleanup.
- Retirement: official constructor explicitly closes the acquired handle on every
  failed StartSession path, preserving the original error; verify on Windows.

### ST-FD-003 — Darwin allocation failures return errors and unwind ownership

- Status: active. Upstream fix: not yet identified.
- Location: `tun_darwin.go`, `New`, stop-pipe and raw read-poller setup.
- Original behavior: common.Must1 panics on allocation failure. Poller failure can
  leave the already-acquired stop pipe open; the caller cannot recover its handle.
- Local difference: stage fallible setup before os.NewFile ownership; close the
  stop pipe and internally created TUN socket on failure. A supplied descriptor
  remains caller-owned on failure and transfers ownership only on success.
- Regressions: `TestNativeTunConstructionFailureRetainsDescriptor` (stop pipe and
  read poller subprocess cases) and `TestNativeTunExternalDescriptorOwnership` in
  `tun_lifecycle_darwin_test.go`. Descriptor exhaustion is isolated to child processes.
- Evidence: both exhaustion cases reproduce the original Must1 panics against an
  overlay of the audited upstream constructor; the patched macOS cases pass.
- Retirement: official constructor has equivalent error/ownership behavior and
  these regressions pass against its unpatched implementation.

### ST-FD-004 — close-on-exec for owned TUN queues, sockets and stop pipes

- Status: active. Upstream fix: not yet identified.
- Locations: Linux openTun (primary and additional queues); Darwin owned TUN
  socket, useSocket and internal/stopfd_darwin.New.
- Original behavior: these raw descriptors can survive exec; fixing only the
  initial Linux descriptor at stack startup leaves extra queues and the pre-start
  window uncovered.
- Local difference: O_CLOEXEC for Linux open; Darwin creation and FD_CLOEXEC under
  syscall.ForkLock. Darwin kqueue already supplies CLOEXEC and is not modified.
- Regressions: `TestNativeTunOwnedQueuesCloseOnExec`,
  `TestNativeTunExternalDescriptorOwnership`,
  `TestUseSocketCloseOnExecAndFailureCleanup`.
- Retirement: upstream covers every listed owned descriptor, and corresponding
  tests pass without our hunks. Record partial resolution by descriptor kind.

## Separate local API extension

### ST-API-001 — download-only native socket splice

This is a local feature, distinct from the constructor fixes. It permits Xray to
hand over only a protocol-ready raw download while retaining the original socket
for its independently processed upload. Full bidirectional Splice remains separate.
The API must preserve EOF/FIN ordering, cancellation, counters and original socket
ownership. It is not an assertion that one-way or two-way transfer is universally
faster. The Xray integration must measure eligible paths separately.

When upstream offers an equivalent feature, prefer it after the Xray compatibility
and lifetime regressions pass. Similar names or a bidirectional Splice API alone
are not sufficient equivalence. Record the replacement revision and remove the
local API only with the coordinated Xray caller update.

Release audit (2026-11-03): ST-API-002 now implements this public download API.
The former non-directional, download-only pending/active implementation has no
remaining constructor or caller. Its `finishDownloadRead` and corresponding
full-Splice error/close branches are removed; `SpliceDownload` and its external
contract remain available. `splicePending` again represents only full ownership,
while directional requests use `goDirectionalSpliceState`. The remaining
`downloadOnly` flag describes an active directional stream without an upload
handoff; it is not a second API implementation. Full/directional reservation,
half-close, EOF and cancellation regressions cover the unified implementation.
Local validation of this cleanup: the complete focused macOS arm64 race suite
passes three repetitions; concentrated engage/close/reservation/concurrent-fallback
race checks pass 30 repetitions. `go vet .`, Linux amd64 and Windows amd64 test
compilation, and Android arm64 package compilation pass. Privileged Linux and
Android runtime checks are required on the final release pin.

### ST-API-002 — independently ready upload and download

- Status: active local extension, not an upstream bug-fix claim.
- Locations: `stack_go_splice_directional.go`, `stack_go_splice.go`, socket helpers
  and the TCP close/receive/writer ownership guards.
- Purpose: let Xray hand over its raw upload only after the final Vision padding
  write, without waiting for download readiness. Either direction may attach first,
  finish first or attach after the other direction reaches EOF.
- Contract: the same comparable connected nonblocking stream socket identifies
  both directions. Only duplicated close-on-exec descriptors are owned by this
  API. Rejection consumes nothing. Each accepted direction has one completion
  callback and independent counters. Original socket ownership and the existing
  full `Splice` contract stay with their callers. Zero-interest upload sockets are
  not polled, preventing an idle HUP loop.
- Regressions: `TestGoDirectionalSplice*`, `TestGoKernelDirectionalSplice`, the
  existing download/full-Splice tests, and Xray's Vision and counter tests.
- Retirement: prefer an upstream directional handoff once these ownership,
  readiness, half-close, backpressure and cancellation contracts pass without our
  implementation. Update both Xray callers and dependency pins together.

### ST-API-003 — borrowed vector write

- Status: active local extension.
- Location: `stack_go_tcp_write_vector.go`.
- Purpose: enter the native writer once for an Xray multi-buffer batch. Slices are
  borrowed synchronously and copied into the existing TCP retransmission store;
  they are never adopted across pools or retained after the call.
- Regressions: `TestGoWriteVector*` covers ordering, concurrent writers, partial
  results, deadlines and close wakeup.
- Retirement: use an equivalent upstream vector write after these tests and Xray
  buffer-release tests pass; do not equate a retaining API with this borrowed API.

### ST-PERF-001 — opt-in local TCP aggregation on plain Linux TUN

- Status: active local performance extension; default is off.
- Locations: `StackOptions.TCPLocalJumbo`, `stack_go_tcp_jumbo.go`, native Linux
  capability detection and TCP output/loss/validated-PTB hooks.
- Scope: Linux/Android, successfully verified plain TUN without virtio/GSO, peer
  exactly matching a configured local TUN address. The caller must guarantee
  delivery to this host, not forwarding or NAT onto another interface. Negotiated
  MSS, congestion accounting units, UDP and default paths are unchanged.
- Safety: full software checksums; payload bounded to 61440 even at maximum MTU,
  with TCP options and during concurrent fallback. Loss, retransmission, validated
  PTB or rejected oversized writes disable aggregation for the flow and use the
  existing retransmission machinery.
- Regressions: `TestGoLocalJumbo*`, `TestGoKernelLocalJumbo` (IPv4/IPv6,
  Cubic/BBR, ordinary/vector/full-Splice writers, injected jumbo loss).
- Retirement: compare upstream aggregation behavior and repeat checksum,
  fallback, ownership and performance controls. Prefer upstream when equivalent;
  keep only still-needed integration differences. Similar throughput alone does
  not establish equivalent packet and lifetime contracts.

## Change references

- ST-FD-001 through ST-FD-004: `8c6765b9b40c2f33da9925fdd48f1e06e2067df6`.
- ST-API-001: `66478c57be4c2807e07023e481d7a6c5a23281db`.
- macOS arm64: focused lifecycle and download API tests pass with `-race`.
- Linux/amd64 and Windows/amd64: new API test binaries compile. Linux privileged
  lifecycle and kernel-transfer regressions are additionally required by CI.

The Xray integration handoff records the exact dependency pin and final CI runs.
Keep that record synchronized when creating a new pin. Separate these patch IDs
even when several fixes share one commit; retire individual hunks as upstream
resolves them, without retaining the other hunks unnecessarily.

### ST-API-004 — cancel retained directional upload after native TCP completion

- Status: active correction to the local directional API, not an upstream bug
  claim. Upstream fix: not yet identified.
- Locations: `stack_go_conn.go`, `CloseRead`, and
  `stack_go_splice_directional.go`, `closeDirectionalRead`.
- Reproduction: download EOF sends native FIN, but client upload remains queued
  behind a full target socket. The final native ACK enters FIN-linger while the
  directional API still owns that upload. Previously `CloseRead` returned without
  cancelling it. If cancellation was queued before the ACK and handled afterwards,
  the duplicate closed but `drainable` kept its receive storage unreclaimable.
- Local difference: permit `CloseRead` only for an already-dead, drainable upload
  still owned by the directional API. Cancellation clears its retained receive
  ownership under `GoConn.access`, including the queued-before-ACK ordering. The
  guard does not read engine-only `deathClass`. Other already-dead connections,
  `CloseWrite`, full `Splice` and the original socket's ownership remain unchanged.
- Regression: `TestGoDirectionalSpliceCloseReadCancelsFinLingerUpload` fails on
  `3855ec8` for active/pending upload and cancellation before/after the final ACK.
  It checks partial bytes, one error callback, duplicate closure, dirty-list and
  slab reclamation, and that the original socket remains writable. The ordinary
  dead-buffer control is
  `TestGoDirectionalSpliceCloseReadPreservesOrdinaryDeadDrain`.
- Local validation: macOS arm64 new close-order/concurrent-ACK cases pass with
  `-race -count=30`; directional, download/full-Splice, lifecycle FD, local-jumbo
  and vector-write regressions pass with `-race -count=3`. `go vet .` and Linux
  amd64, Windows amd64 and Android arm64 test-binary compilation pass. Privileged
  Linux runtime validation of this correction remains for the publishing CI.
- Retirement: carry these regressions with the ST-API-002 replacement; remove
  this correction only when an equivalent upstream API releases both the owned
  direction and retained receive storage under the same cancellation orderings.

### ST-PERF-002 — bounded 128KiB socket download batches

- Status: active local performance parameter, not an upstream bug claim.
- Location: `stack_go_splice.go`, `goSpliceReadChunk`, 64KiB to 128KiB. The
  existing `writeBudget`, congestion/window, transmit-capacity and memory-share
  limits still bound every read. Socket ownership and EOF handling are unchanged.
- Evidence: Xray experiment run `41500278151`, source
  `20dbdaa46db10f46e63118f3b00c23878bb101c3`, compares dependency overlays at
  64/128/256KiB on the same Linux x86-64 runner, Go 1.27.3, GOMAXPROCS=4,
  actual MTU 9000. Five randomized repetitions cover nine bulk cases and four
  mixed-flow cases; all 195 rows require native handoff and payload verification.
- Paired 128KiB versus 64KiB medians: plain download throughput +9.93% with
  whole-process CPU/4MiB -6.11%; Vision download CPU -3.82%. Four-flow TLS direct
  and Vision throughput improve +7.53%/+6.97%, with the slowest flow
  +7.44%/+6.52% and Jain index at least 0.9997. Single-flow TLS throughput has
  no general improvement; direct TLS download is -2.47% in the paired median.
  These process measurements include application TLS and the local Vision node,
  and do not establish Android throughput, VPN CPU attribution or battery savings.
- Latency tradeoff: 128KiB mixed four-flow p99 changes +0.34%/+3.06% in paired
  medians, with samples in both directions. Single-flow Vision worst probe gap
  increases from a 3.511ms median to 4.514ms. The chosen batch is not a claim
  that every latency improves. 256KiB is rejected: its TLS-direct four-flow p95
  increases in all five repetitions (paired median +6.28%), and both single-flow
  TLS probe medians increase in all five repetitions.
- Regression: `TestGoDownloadSpliceReadBatchBudget` queues a real socket payload
  above 64KiB, checks an individual larger read when budget permits, and retains
  smaller-capacity backpressure, byte ordering, counters and one EOF completion.
  Existing zero-window, directional, download/full-Splice, vector, jumbo and
  memory tests remain required before pinning this dependency.
- Local validation: the new socket regression passes on macOS arm64 with
  `-race -count=10`; restoring only the 64KiB constant through an overlay fails
  its large-read assertion. Directional, download/full-Splice, local-jumbo and
  vector tests pass with `-race -count=3`; `go vet .` and Linux amd64/Windows
  amd64 test-binary compilation pass. Not run: `TestGoMemory*` runtime checks on
  this Mac; their real utun setup returns `Connect: operation not permitted`.
  The Linux privileged CI step includes these memory cases and must pass before
  this dependency is treated as validated for the app.
- Retirement: compare future upstream batch selection and retain its implementation
  when equivalent ownership, bounds and measured tradeoffs pass these controls.
  Prefer an upstream improvement over preserving this constant; record replacement
  revision and remove only the local parameter hunk after revalidation.

## 2026-12-02 — alpha.16 native engine transplant

The integration baseline is official `f1dd9d4d8bb9b62ab9134ba0d71b220c87af20c3`,
selected by sing-box alpha.16. Upstream rewrote its history, so the old local
integration is transplanted and its ancestry retained separately; this is not
an automatic merge of the experimental Mac worktree. The complete old patch
set, including ST-API-004 and ST-PERF-002, is retained. The former download-only
internal implementation remains retired. No equivalent upstream directional or
borrowed-vector API was found. Upstream still has the documented raw-FD Linux
failure cleanup, Windows session failure and Darwin construction/CLOEXEC gaps.
The previous Darwin upstream-only regression evidence uses this same baseline.
The removed dnsinfo package is retained verbatim for existing Mac consumers;
Android does not import it. Mac installation and pins are unchanged.

The transplant initially confused above-MSS local software jumbo frames with
hardware GSO. Transmit frames now request GSO only when the platform actually
supports segmentation. Checksum offload remains independently selectable.
The test I/O explicitly declares its capabilities rather than inheriting the
new memory TUN's socket/offload features. The capability matrix covers IPv4/6,
timestamps, vector and contiguous-buffer writers, software checksums, checksum
only, and segmentation plus checksum. An overlay removing just the segmentation
capability guard fails all eight checksum-only scenarios; the final source
passes the matrix and the retained jumbo/vector regressions with race detection
three times. Directional/full/download splice and constructor/lifetime focused
race regressions also pass three times. Windows test binary compilation and
scoped vet pass locally.

Validation is still in progress: Android root kernel tests run in a separate
network namespace, and Linux CI must validate offload, memory TUN, stream,
recovery, resource and descriptor behavior. Android's normal policy routing
prevented the first standalone fixture setup; those failed attempts are retained
and are not passing checks. This entry does not authorize a stable app release
before the final core, APK, CI and device acceptance gates pass.

### Final capability-revocation correction — 2026-12-02

The final implementation restores upstream's transmitFrame offload expression.
The producer's actual-segmentation guard already prevents plain/checksum-only
local jumbo from acquiring gsoSize. Rechecking capabilities during frame building
was redundant and changed the public MemoryTun.SetOffload revocation contract:
revocation between frame selection and construction discarded GSO metadata,
causing MemoryIO to emit IP fragments instead of software TCP segments. Linux
native capabilities do not have this revocation path; this does not establish
that the old published Android application had the defect.

Eight deterministic revoked-memory cases use the real MemoryIO.enqueue writer
and verify TCP segmentation, MSS/MTU bounds, software checksums, sequence and
payload order. All pass with Go1.27.4 race detection three times. An overlay
restoring only the extra capability recheck fails all eight cases on the IP
fragment/checksum assertion. Blocked retries continue preserving frame metadata.
This retires that experimental extra hunk while retaining the producer guard.
## Native data plane Phase 1 — directional close and transmit ownership

An upload-only socket handoff leaves the ordinary download transmitter in
charge. The engine now selects its download splice path only when the splice
owns that direction. Opening a blocked window or retrying a blocked device
write wakes the correct transmitter. After accepted ordinary writes drain,
the engine sends FIN and the ordinary worker exits without waiting for the
independent upload to close. A discarded jumbo path also no longer inflates
the segmentation bound.

`TestGoDirectionalUploadOnlyOrdinaryDownloadBlockedAndFin` covers zero
window and device write backpressure with a real upload handoff socket. The
control on the pre-fix source fails both cases. Consumers can check
`SupportsDirectionalSplice` once to avoid repeated handoff attempts on an
unsupported device while preserving transient eligibility checks.

Phase 0 was not run. The controlled device comparison requires simultaneous
handoff, retransmission, frame-drop and CPU profile evidence. ST-PERF-002 stays
at 128 KiB and no claim is made about its effect on the no-jumbo result.

## Native data plane Phase 2 — vector reads and direct packet handoff

`GoConn.ReadVector` uses the existing read lock, handshake gate, deadline
and first-buffer waiter. A ready call copies contiguous bytes into the
caller’s slices without waiting to fill them or retaining slab storage.
Consumption and receive-window updates apply to the total copied range.
Directional upload still requires exclusive access to the same read path.

Xray uses the existing packet splice API. For address-and-port-dependent
Go flows, the engine can recover the original tuple from its flow key.
FakeIP and explicit redirects keep that full tuple on replies. Ordinary
same-family replies keep Full-Cone behavior and cross-family replies use
the original target. Endpoint-independent mappings and restricted filters
retain upstream behavior.
Packet downlink callbacks count payload bytes accepted by the device.
Each platform returns the accepted byte total along with any batch error,
so successful packets still count when another packet fails.

## Native data plane Phase 3 — Android comparison

Six runs on the same isolated Android device used a plain MTU 1500 TUN
descriptor and synthetic loopback fixtures. Xray native Direct UDP measured
10.02 CPU s/GiB and 0.219% median loss with local jumbo enabled. Stock sing-box
1.15 alpha.16 measured 9.95 CPU s/GiB and zero loss. With local jumbo disabled,
Xray native Direct TCP download measured 100.9 MB/s and 6.26 CPU s/GiB, while
the stock control measured 170.1 MB/s and 4.22 CPU s/GiB. ST-PERF-002 remains
at 128 KiB. These measurements leave the no-jumbo TCP cause unresolved.

## 2026-12-02 — Direct UDP receive queue and ST-PERF-002 confirmation

The Direct UDP Android diagnostic attributed the missing replies to the
Xray outbound UDP socket's receive queue. The per-socket drop deltas of
1,074 and 1,310 exactly matched `Udp.RcvbufErrors` and missing replies
in the two runs. Xray now requests 8 MiB receive and send queue limits
at native handoff, after preflight and draining cached packets. The
effective size is set by the OS. Sing's packet splice API is unchanged.

The Android preflight measured 16 MiB effective receive and send limits
and zero drops on the Xray outbound socket in both 8-second runs.
End-to-end loss was zero in the first run. In the second run, all 7,669
missing Xray replies were accounted for by 5,086 drops on the test TUN's
TX path and 2,583 drops on the test client's receive socket.

The Stage 1 rerun followed a 75-second screen-off idle period. At MTU 1500
and nominal 25 kpps, Xray received all 189,425 and 188,350 packets at
23.678 and 23.544 kpps. Stock sing-box received all 190,775 and 191,675
packets at 23.847 and 23.959 kpps. All four runs measured 0.000% loss.
The Xray receive and send limits were 16 MiB in both runs. Its socket,
TUN RX/TX, and userspace drop counters and `Udp.RcvbufErrors` deltas were
zero. The two-round Stage 1 gate passed.

Keep ST-PERF-002 at 128 KiB. With Jumbo disabled on an MTU 1500 Android
TUN, the two paired runs delivered 150.3 and 179.2 MB/s at 128 KiB versus
104.2 and 133.8 MB/s at 64 KiB. Relative to 128 KiB, the smaller batch was
25%–31% slower. Both sizes recorded zero TCP retransmissions and zero TUN
data frame drops. The 128 KiB CPU profile attributed 1.43% of cumulative
samples to `runtime.netpoll`. The Xray release scope keeps the existing
directional TCP handoff and excludes the conditional Phase 2.4 full-duplex
splice.

## 2026-12-03 — full stream epoll ownership and local jumbo warning

Retain ST-PERF-001 and ST-PERF-002, including the 128 KiB socket read limit.
On Linux and Android, a full TCP splice keeps its epoll registration when
its interests are temporarily empty. It uses an edge-triggered MOD until
readiness is needed again and removes the entry on detach. ERR/HUP still
reach a stalled stream. A socket error closes the splice promptly, while
an orderly hangup with pending bytes leaves them available for delivery
when the TUN window reopens. This behavior is scoped to full-stream splice.
Retire this change when upstream preserves equivalent dormant ownership
and passes the stalled-window reset, hangup, and descriptor regressions.

Requesting local TCP jumbo frames produces one Go stack startup warning
if no local TUN address is configured, the platform or device lacks the
capability, or the Linux queue uses packet information or virtio/GSO
headers. These queues continue using standard frames. The default-off
configuration emits no warning.

## FIN receive-tail snapshot race — 2026-12-06

The f1dd9d4d upstream receive paths can observe an empty receive snapshot,
then observe a later FIN after the engine has published a final data segment.
Returning EOF based on the newer FIN while retaining the older empty snapshot
can hide queued tail bytes. The Xray fork's ReadVector path shares this logic.
`receiveResult` now distinguishes explicit shutdown/errors from FIN/death with
still-drainable queued data; Read, WaitReadBuffer and ReadVector recheck the
available cursor after a non-terminal result before parking. Existing explicit
CloseRead, error precedence, and dead FIN-linger drain policies remain in place;
this does not change the existing priority of already buffered data within the
read loops. Deterministic state and in-memory Write(37)+CloseWrite regressions
cover the three paths. The state test fails against the pre-fix code, but does
not establish that a particular CI failure used this interleaving. Retire this
patch only after the upstream implementation prevents the same interleaving and
all three read-path, shutdown/error, and FIN-linger regressions pass.
