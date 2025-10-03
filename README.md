
# File Bundler

Bundles large volumes of files into ZIP archives with **parallel processing**, **mandatory SHA256 checksums**, **CRC+SHA verification**, **atomic writes**, and **resume capability**. Enforces per-ZIP limits: **≤10,000 files** and **≤1,000,000,000 bytes** (decimal 1.0 GB).

> Performance note: this is I/O-bound. Disk speed is usually the bottleneck. SSD/NVMe will be far faster than HDD/NAS.

## Requirements
- Python **3.8+** (standard library only; no external deps)
- POSIX-like filesystem recommended (uses atomic `os.replace`)

## Usage

```bash
python bundler.py --source SRC --output OUT [--workers N] [--max-files N] [--max-size-gb N] <command>
```

**Commands**
- `plan`    — Scan `SRC`, plan bundles, and exit
- `run`     — Create all pending/failed bundles now (safe to re-run)
- `status`  — Show progress summary and exit
- `verify`  — Re-verify **all completed** bundles (CRC + SHA256 re-read)

**Options**
- `--workers N`     — Parallel workers (default: CPU cores − 1)
- `--max-files N`   — Max files per ZIP (default: 10,000)
- `--max-size-gb N` — Max size per ZIP in **decimal** GB (default: 1.0 → 1,000,000,000 bytes)
- `--db PATH`       — Optional SQLite DB path (default: `OUT/bundler.db`)

## Examples

```bash
# Plan
python bundler.py --source /data/files --output /data/bundles plan

# Run (and resume if needed)
python bundler.py --source /data/files --output /data/bundles --workers 20 run

# Status
python bundler.py --source /data/files --output /data/bundles status

# Verify all done bundles (CRC + SHA256 from ZIP contents)
python bundler.py --source /data/files --output /data/bundles verify
```

## Worker Count

Start with `CPU cores - 1`. If storage is fast and not saturated (`iostat -x 1`), you can raise to ~`1.5 × cores`. Back off if `util` ~100% or latency climbs.

## How It Works

1. Scans the source directory and registers files in a SQLite database (WAL mode)
2. Plans bundles with a greedy bin packing approach (uses a **98%** safety margin to avoid limit overruns)
3. Streams each file **once** into the ZIP while computing SHA256
4. After writing a ZIP, performs **CRC test** and **full SHA256 re-read** for every entry
5. Writes to `*.zip.part` and atomically renames to final `.zip` when verification passes
6. Tracks progress in the database for safe resume; failed bundles are **retried** on the next `run`
7. Bundle names are monotonic (`bundle_000001.zip`, …); numbering **continues across runs**

If interrupted, simply re-run the same `run` command. It resumes from where it stopped.

## Operational Notes

- **Single runner per output/DB directory.** Do not run two processes against the same `--output` at once.
- Auto-planning occurs on `run` **only when there are no pending or failed bundles**.
- Zip64 is enabled; compression is `deflated` by default.

## Troubleshooting

**It’s slow.** Use `iostat -x 1` to check disk saturation. Lower `--workers` if the disk is 100% utilized; raise if there’s headroom.

**Interrupted run.** Re-run the same `run` command. Partial `*.zip.part` files are cleaned automatically.

**Some bundles failed.** Re-run `run`. It will retry failed bundles; check `status` for counts. Use `verify` for an integrity sweep.

**Start over.** Delete `bundler.db` and all `.zip` files in `--output`, then run `plan` followed by `run`.
