# Cargo Rotation Filename Design: Why v6 Names Include a UUID

## The question

While reading test logs, the rotation file names look needlessly long:

```
cargo-v2_db.users.mxo9olll_000000000003-12050d52-76c6-4d63-8891-196dc5deadaf.nocluster.pending.jsonl
cargo-v2_db.users.mxo9ollo_000000000004-d1a6767c-e046-4291-8e03-b5d5bc53aac0.nocluster.pending.jsonl
```

The old versions derived names from a timestamp plus an in-process counter. Why does v6 add a UUID?

## Filename anatomy

```
cargo-v2_db.users.mxo9olll_000000000003-12050d52-76c6-4d63-8891-196dc5deadaf.nocluster.pending.jsonl
└──┬──┘ └───┬────┘ └──┬───┘ └──────┬──────┘ └─────────────┬──────────────────┘ └──┬────┘ └────┬─────┘
prefix  table   Date.now()       in-process       randomUUID()            cluster worker   format
                .toString(36)     counter, 12      (the new part)          id               suffix
                "mxo9olll"        zero-padded
                                  "000000000003"
```

For comparison, the v5.2.0 name (`src/cargo.ts` at that tag, line 399):

```
cargo_db.users.mxo9olll_3.nocluster.uncommitted
                        └─ timestamp + in-process counter, nothing else
```

Note that the **process id never took part in rotation file names** — not in v5,
not in v6. It only ever appears in the transient temp suffix: in
`.writing.2213244.51` the `2213244` is the pid and `51` is the payload byte
count. That suffix still exists today.

## Why the old scheme stopped being enough

The v5.2.0 uniqueness space was *millisecond timestamp + in-process counter*.
That is sufficient while exactly one process writes into the cargo folder.
But POSIX `rename()` has a fatal property: **when the target already exists it
silently replaces it**. If two processes on the same millisecond reach the same
counter value with the same worker id (every fork-mode process reports itself as
`nocluster`) — think pm2 fork mode with several instances sharing one volume, or
a crash followed by a restart — both generate the same name and the second
rename **overwrites the first batch without any warning** = silent data loss.

## Why v6 needs the UUID

The v6 refactor ("Publish immutable batches", "Claim uploads atomically")
changed the core protocol: **every flush publishes one immutable batch file, and
the whole lifecycle is driven by three renames — lock-free and
coordination-free**:

| Rename                        | Code location | Purpose                                                            |
| ----------------------------- | ------------- | ------------------------------------------------------------------ |
| `temp → dest` (publish)       | `cargo.ts` persist() | The batch lands under a unique name; its content never changes again |
| `file → .uploading.<pid>.<uuid>` (claim) | `cargo.ts` commitRotations() | **The rename is the lock**: competitors see ENOENT and back off; no communication needed |
| `.uploading.* → original name` (release/recover) | `cargo.ts` commitRotations() | Files abandoned by a crashed worker are adopted by any live worker |

All three landing names must be **absolutely unique across processes and across
restarts, without any coordination**, because:

1. **Claims rely on rename mutual exclusion.** If two processes could ever
   generate the same target name, the "lock" degenerates back into the v5-style
   silent overwrite.
2. **Crash recovery requires that old names can be reborn safely.** When a
   process dies it leaves `.uploading.<pid>.<uuid>` files behind. After a
   restart the pid may be **recycled by the OS**, the counter **starts at
   zero**, and the timestamp can land in the same millisecond — so
   timestamp+counter can collide with a name from the previous life of the
   process. The UUID guarantees that a "new incarnation" of a process can never
   generate a filename from an "earlier incarnation", so the recovery logic can
   safely treat any leftover as adoptable.
3. **`flag: "wx"` on the temp file guards publish conflicts.** The
   `.writing.<pid>.<bytes>` temp file is created exclusively; a name collision
   raises an error instead of overwriting.

In one sentence: **the timestamp provides readability/sorting, the counter
disambiguates the same process within the same millisecond, and the UUID provides
absolute uniqueness across processes and restarts — it replaces the no-longer-true
assumption that only one process ever writes to the folder, at the cost of 36
extra characters in the file name.**

## Side benefits

- `commitRotations` uploads in **lexicographic filename order** (README: "oldest
  rotations first"). `timestamp_12-digit-padded-counter` guarantees that
  lexicographic order equals chronological order. The UUID tail does not take
  part in the ordering semantics — when prefixes tie, the batches from the same
  process and millisecond have no ordering dependency anyway.
- The pid stays in `.uploading.<pid>.<uuid>` purely as a **diagnostic** — it
  answers "which process left this abandoned upload behind" during incident
  analysis. It deliberately does not carry uniqueness responsibility, because
  pids get recycled.

## Cost assessment

Longer file names versus lost data: for a write-behind queue whose motto is
"better duplicated than lost", this is an easy trade. It is also the foundation
of the first 6.0.0 CHANGELOG entry: "Each flush publishes immutable files.
Workers claim files by rename and recover abandoned writes and uploads."
