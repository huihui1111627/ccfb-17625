# engine

The engine is the whole sync: a `Hub` that owns the center directory and
`Client`s that own each robot directory, plus the compact protocol between them.
The radio between them is `internal/simnet`; the hub never reads a robot's disk
behind its back, it asks the client with a message whose encoded length is
charged to the link.

## Data flow of one robot's run

1. **inventory** — hub asks for the robot file list plus the block index of
   every local file at the run's chunk spec. This is the one sizeable metadata
   message; its bytes are apportioned across files by path length so the
   report totals equal the link meter.
2. **plan** — for each hub file, `plan.Build` chunks the file at the coarse
   spec, asks the robot `resolve` (a batch of content IDs, a candidate list and
   a spec) for each unresolved span, and repeats at a finer spec for what
   missed. The output is a tiled piece list: reuse-from-robot-file or new-from-
   hub. Planning only touches hub bytes and robot metadata.
3. **stage** — one message per changed file carrying the piece list. The robot
   builds the target in its work dir by copying the reuse pieces (from the
   candidate files and from the staged copy of itself), and replies with the
   new-byte ranges it already has from an interrupted attempt. The reply is
   computed from the staged file on disk, so it is authoritative.
4. **data** — the hub sends only the missing new-byte ranges, in `ChunkBatch`
   sized messages, each acked and each persisted as the resume point.
5. **commit** — after every file is staged, one message asks the robot to
   SHA-256 verify and rename all of them. Nothing is committed before that, so
   an interruption never leaves a mixed directory, and a commit cannot destroy
   a file another file's plan was still reading.
6. **delete** — when the policy allows it, the keep list and the client's
   `DeletableGlobs` decide which extras go.

`RunAllConverged` runs `RunAll`, then checks with the cheap `PlanDiffFast`
whether anything still differs and repeats, bounded. It exists because a hub
file edited mid-run can be committed from a stale snapshot: the extra pass
makes the end state byte-identical without operator intervention.

## Byte accounting

Every exchange goes through `link.Push`/`link.Pull` with the exact encoded
request and reply lengths. Per-file `BytesSent = MetaBytes + DataBytes`, where
the split comes from measured link counters (including retransmissions), and a
test asserts `Σ BytesSent == link Down+Up` for a single robot.

## Wire

One byte type tag and little-endian varints; content IDs are raw 8 bytes (a
varint of a random 64-bit hash is *bigger*, so this is the floor: 44-byte
request header + 8 bytes per ID, replies carry merged hit runs). `go test
-run TestWireSizes` pins the sizes.

## Concurrency and crash safety

`Hub.Sync` is safe per robot and serialised per robot by a run lock. The hash
cache (`WorkDir/hub.idx`) is guarded and persisted, so a three-robot round
hashes each hub file once and a restart does not re-read gigabytes. Pending
progress is written atomically after every data batch. Staged files and their
metadata live under the client work dir and survive a process restart.
