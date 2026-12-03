# Changelog

## [Unreleased]

### Built on the newest `@rljson` packages

- `@rljson/rljson` is the newest
  releases, all on `@rljson/rljson` 0.0.92, so an application that uses
  this package gets one copy of each.
- `pnpm run lint` type-checks first (`tsc --noEmit`): a type error fails
  the lint, and with it the commit check.

### The rljson DNA 0.4.0: docs language first, no prompts hook

- `@rljson/dna-rljson` 0.4.0, on dna-gg 2.0: the guides and templates of the
  DNA live in `doc/en/`, `doc/de/` and `doc/fa/`. The Claude Code hook that
  would keep every prompt in a project management repo is gone, with
  `.claude/hooks` and `.claude/settings.json`. New are the architecture guide
  and the `/gg-review-architecture` skill.
- The own documentation follows: `doc/<file>` to `doc/en/<file>`, the blog
  posts to `pm/<lang>/2026-Q4/blog/`. The links point to the new places.

## [0.2.0]

### Unlisted blocks are collected, the disk usage is reported

- **`collectGarbage({ graceMs })`** removes the block files no blob file
  lists any more, once they were last stored more than `graceMs` ago (default
  `BsFs.defaultGraceMs`, ten minutes), and the directories they leave empty.
  It resolves to `{ removedBlocks, freedBytes }`.
- **It errs on the side of keeping:** a blob file that cannot be read makes it
  reject before anything is removed; the blocks of the blobs this instance is
  writing stay whatever their age; storing a block and removing it never
  overlap; one sweep runs at a time, a second call after the first.
- **Storing a block that is stored already sets its modification time to
  now** (`setBlob`, `setBlock`); `setBlobBlocks` does the same for the blocks
  it lists. The grace period counts from there.
- **`usage()`** resolves to `{ blobs, blocks, bytes }`: the blob files, the
  block files and the bytes of the block files on disk.
- New types: `CollectGarbageOptions`, `CollectGarbageResult`, `BsFsUsage`.

### Ids are checked before they become paths — security fix

- **A blob or block id must be plain:** one or more letters, digits, `-` and
  `_`, the characters of every id the store makes. An id with `/`, `\`, `.`
  or any other character, or an empty one, never becomes a path, so it can no
  longer read, change or delete a file outside the store.
- **`blobExists` and `blockExists` answer `false`** for such an id without
  touching the disk. **`getBlob`, `getBlobStream`, `getBlobBlocks`,
  `getBlobProperties`, `getBlock`, `deleteBlob`, `generateSignedUrl` and
  `setBlobBlocks` reject** with `Invalid blob id: "<id>"` or
  `Invalid block id: "<id>"`; so does reading a blob whose file lists such a
  block id. `setBlobBlocks` checks all ids before it touches anything.

## [0.1.0]

### Blobs are stored as blocks — breaking

- **New layout.** `blocks/` holds each block once (`ab/cd/ef/gh/<blockId>`),
  `blobs/` holds each blob as a JSON file with its properties and its block
  list. Two versions of a file that share most of their bytes share most of
  their blocks on disk.
- **The block calls of `Bs`:** `getBlobBlocks`, `getBlock`, `blockExists`,
  `setBlock`, `setBlobBlocks`. A stream is cut into blocks as it arrives and
  never held whole.
- **`deleteBlob` deletes the blob's file;** its blocks stay, other blobs may
  contain them.
- **`removeOldLayout()`** deletes what the layout before blocks left in the
  base directory — one file per blob, in directories of two characters — which
  this version cannot read. Everything else in the base directory stays.

### CLAUDE.md keeps this repo's own rules

- The rules every rljson repo shares (coverage, pinning, docs, releases,
  reviews) come with the rljson DNA: `doc/guides/rljson-guide.md` and
  `doc/guides/for-ai/rljson-review-guide.md`. `CLAUDE.md` no longer repeats
  them and no longer describes the old `gg one` workflow.

## [0.0.6]

### Developed in gg tickets

- **Developed in gg tickets.** The repo carries the rljson DNA (`@rljson/dna-rljson`): gg's `/gg-*` skills, the guides and the quick check (`.github/workflows/quick_check.yaml`).
- **Pull requests are checked by the quick check** (`gg one did commit`: every commit went through gg's local lint, tests and coverage). `Build and Test` runs on `main` after the merge.
- **`install-conformance-tests.js`** takes the conformance tests from a linked sibling checkout, which has no `dist/`, by running that checkout's `deploy-conformance-tests.js`.
- **`tsconfig.json` lists `node` in `types`:** TypeScript 6 includes no `@types` by default.
- **vitest also runs `test/**/*.test.ts`,** where gg's release writes the version test.
- **Dependencies raised to their newest versions** (TypeScript 6 among them).

### Releases go through gg

**What changed for contributors.** The CI no longer publishes:
`.github/workflows/publish.yml` is disabled, and a release happens only when
the owner runs `gg one do publish`, which merges first and uploads only what
`main` holds (`--merge-only` merges without a release). CLAUDE.md describes
the whole workflow through gg — `gg one do create ticket`, `gg one do
commit`, `gg one do push`, `gg one do publish`. The scripts gg replaces —
`create-branch.js`, `push-branch.js`, `wait-for-pr.js`, `publish-to-npm.js`,
`add-version-tag.js` — are removed.

## [0.0.5]

### `setBlob` writes a stream through to disk

A stream handed to `setBlob` used to be collected into a Buffer first, because
the store is content-addressed and the path a blob belongs at is derived from its
own hash — so the destination is unknown until the last byte has been read. That
cost the whole file in RAM twice over: once for the Buffer, and again inside
`hshBuffer`, which copies its input into a padded working buffer.

The bytes now land in a temp file while a running SHA-256 consumes them, and the
finished digest decides where that file is moved.

- The incremental digest agrees exactly with `hshBuffer` — SHA-256 in base64url,
  truncated to 22 characters — verified across the block boundaries where a
  padding mistake would show (0, 1, 55, 56, 63, 64, 65 bytes) and across split
  feeds. They have to agree: a blob stored under a different id is one that
  deduplication can never find and that every existing reference misses.
- The staged file is removed on both outcomes. A re-send of an already-stored
  blob takes the dedup path, and that path used to be able to leak a full copy of
  the file.
- **Removed** `toBuffer`'s stream branch, now dead, and narrowed its parameter to
  `Buffer | string` so a third shape has to choose a path rather than getting the
  buffering one by default.

Requires `@rljson/bs` 0.0.27.

## [0.0.3]

- `BsFs.setBlob` now writes the blob and its metadata **atomically** (stage in a
  sibling `.tmp`, then `rename` over the target), so a crash mid-write can never
  leave a half-written, hash-mismatched blob. Concurrent writes of identical
  content (content-addressed → same target) are tolerated: if a peer's rename
  won the race, an existing target counts as success.
- `BsFs.getBlob` range requests now read **only the requested window** off disk
  via a positional `fileHandle.read`, instead of loading the whole (possibly
  multi-GB) blob into RAM just to slice it. Exclusive-end `[start, end)`
  semantics unchanged; a missing `end` reads to the blob end and an `end` past
  the blob size is clamped.

## [0.0.1]

Initial commit.
