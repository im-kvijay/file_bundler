
#!/usr/bin/env python3
import argparse
import re, hashlib, os, signal, sqlite3, sys, threading, zipfile
from dataclasses import dataclass
from multiprocessing import Pool, cpu_count
from pathlib import Path
from typing import List, Tuple

CHUNK = 1024 * 1024
DEFAULT_MAX_FILES = 10_000
DEFAULT_MAX_SIZE_BYTES = 1_000_000_000
SAFETY_MARGIN = 0.98

class BundlerDB:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.lock = threading.Lock()
        self._setup()

    def _setup(self):
        cur = self.conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY,
                path TEXT UNIQUE NOT NULL,
                size INTEGER NOT NULL,
                mtime REAL NOT NULL,
                hash TEXT,
                bundle_id INTEGER,
                status TEXT NOT NULL DEFAULT 'pending'
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bundles (
                id INTEGER PRIMARY KEY,
                name TEXT UNIQUE NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                file_count INTEGER DEFAULT 0,
                size_bytes INTEGER DEFAULT 0,
                error TEXT
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_files_status ON files(status)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_files_bundle ON files(bundle_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_bundles_status ON bundles(status)")
        self.conn.commit()

    def upsert_file(self, path: str, size: int, mtime: float):
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("SELECT id, size, mtime, status FROM files WHERE path=?", (path,))
            row = cur.fetchone()
            if row is None:
                cur.execute(
                    "INSERT INTO files(path,size,mtime,status) VALUES (?,?,?, 'pending')",
                    (path, size, mtime)
                )
            else:
                fid, old_size, old_mtime, status = row
                if (old_size != size or abs(old_mtime - mtime) > 1e-6) and status != 'done':
                    cur.execute(
                        "UPDATE files SET size=?, mtime=?, status='pending', bundle_id=NULL, hash=NULL WHERE id=?",
                        (size, mtime, fid)
                    )
            self.conn.commit()

    def mark_file_done(self, file_id: int, sha256: str):
        with self.lock:
            self.conn.execute("UPDATE files SET status='done', hash=? WHERE id=?", (sha256, file_id))
            self.conn.commit()

    def assign_to_bundle(self, file_ids: List[int], bundle_id: int):
        with self.lock:
            self.conn.executemany("UPDATE files SET bundle_id=? WHERE id=?", [(bundle_id, fid) for fid in file_ids])
            self.conn.commit()

    def iter_pending_files(self):
        cur = self.conn.cursor()
        for row in cur.execute("SELECT id, path, size FROM files WHERE status='pending' AND (bundle_id IS NULL OR bundle_id NOT IN (SELECT id FROM bundles WHERE status='processing' OR status='done')) ORDER BY size DESC"):
            yield row

    def files_for_bundle(self, bundle_id: int) -> List[Tuple[int, str, int]]:
        cur = self.conn.cursor()
        return list(cur.execute("SELECT id, path, size FROM files WHERE bundle_id=? ORDER BY id", (bundle_id,)))

    def create_bundle(self, name: str, file_count: int, size_bytes: int) -> int:
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("INSERT INTO bundles(name,status,file_count,size_bytes) VALUES (?,?,?,?)",
                        (name, 'pending', file_count, size_bytes))
            self.conn.commit()
            return cur.lastrowid

    def mark_bundle_processing(self, bundle_id: int):
        with self.lock:
            self.conn.execute("UPDATE bundles SET status='processing' WHERE id=?", (bundle_id,))
            self.conn.commit()

    def mark_bundle_done(self, bundle_id: int):
        with self.lock:
            self.conn.execute("UPDATE bundles SET status='done', error=NULL WHERE id=?", (bundle_id,))
            self.conn.commit()

    def mark_bundle_failed(self, bundle_id: int, error: str):
        with self.lock:
            self.conn.execute("UPDATE bundles SET status='failed', error=? WHERE id=?", (error, bundle_id))
            self.conn.commit()

    def pending_bundles(self):
        cur = self.conn.cursor()
        return list(cur.execute("SELECT id, name FROM bundles WHERE status='pending'"))

    def failed_bundles(self):
        cur = self.conn.cursor()
        return list(cur.execute("SELECT id, name FROM bundles WHERE status='failed'"))

    def all_done_bundles(self):
        cur = self.conn.cursor()
        return list(cur.execute("SELECT id, name FROM bundles WHERE status='done'"))

    def summary(self) -> str:
        cur = self.conn.cursor()
        bundles = dict(cur.execute("SELECT status, COUNT(*) FROM bundles GROUP BY status").fetchall())
        files = dict(cur.execute("SELECT status, COUNT(*) FROM files GROUP BY status").fetchall())
        def g(d, k): return d.get(k, 0)
        return (
            f"Bundles - pending:{g(bundles,'pending')} processing:{g(bundles,'processing')} "
            f"done:{g(bundles,'done')} failed:{g(bundles,'failed')}\n"
            f"Files   - pending:{g(files,'pending')} processing:{g(files,'processing')} "
            f"done:{g(files,'done')} failed:{g(files,'failed')} skipped:{g(files,'skipped')}"
        )

from pathlib import Path

@dataclass
class PlanBundle:
    name: str
    files: List[Tuple[int, str, int]]
    total_size: int

def scan_and_index(db: BundlerDB, source_dir: str):
    src = Path(source_dir)
    for root, _, files in os.walk(src):
        for fn in files:
            p = Path(root) / fn
            try:
                st = p.stat()
            except FileNotFoundError:
                continue
            db.upsert_file(str(p), st.st_size, st.st_mtime)

def next_bundle_index(db: BundlerDB) -> int:
    cur = db.conn.cursor()
    names = [r[0] for r in cur.execute('SELECT name FROM bundles').fetchall()]
    mx = 0
    for n in names:
        m = re.search(r'bundle_(\d{6})\.zip$', n)
        if m:
            mx = max(mx, int(m.group(1)))
    return mx + 1

def greedy_plan(db: BundlerDB, max_files: int, max_size: int, output_dir: str) -> List[PlanBundle]:
    bundles: List[PlanBundle] = []
    cur_files: List[Tuple[int, str, int]] = []
    cur_size = 0
    cur_count = 0
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    pending = list(db.iter_pending_files())
    idx = next_bundle_index(db)
    for fid, path, size in pending:
        next_count = cur_count + 1
        next_size = cur_size + size
        if next_count > max_files or next_size > int(max_size * SAFETY_MARGIN):
            if cur_files:
                name = f"bundle_{idx:06d}.zip"
                bundles.append(PlanBundle(name, cur_files, cur_size))
                idx += 1
            cur_files, cur_size, cur_count = [], 0, 0
        cur_files.append((fid, path, size))
        cur_size += size
        cur_count += 1

    if cur_files:
        name = f"bundle_{idx:06d}.zip"
        bundles.append(PlanBundle(name, cur_files, cur_size))

    for b in bundles:
        bid = db.create_bundle(b.name, len(b.files), b.total_size)
        db.assign_to_bundle([fid for (fid, _, _) in b.files], bid)

    return bundles

def _stream_file_into_zip(zipf: zipfile.ZipFile, arcname: str, src_path: str) -> str:
    sha256 = hashlib.sha256()
    with open(src_path, 'rb') as fsrc, zipf.open(arcname, 'w') as fdst:
        while True:
            chunk = fsrc.read(CHUNK)
            if not chunk:
                break
            sha256.update(chunk)
            fdst.write(chunk)
    return sha256.hexdigest()

def _deep_verify_sha256(zip_path: str, source_dir: str, files: List[Tuple[int, str, int]], expected_hashes: dict):
    with zipfile.ZipFile(zip_path, 'r') as z:
        bad = z.testzip()
        if bad is not None:
            raise RuntimeError(f"CRC check failed for entry: {bad}")
        for fid, src, _ in files:
            arc = os.path.relpath(src, source_dir)
            h = hashlib.sha256()
            with z.open(arc) as f:
                while True:
                    chunk = f.read(CHUNK)
                    if not chunk:
                        break
                    h.update(chunk)
            if h.hexdigest() != expected_hashes[fid]:
                raise RuntimeError(f"SHA256 mismatch for {arc}")

def _atomic_zip_write(tmp_path: str, final_path: str):
    Path(final_path).parent.mkdir(parents=True, exist_ok=True)
    os.replace(tmp_path, final_path)

def _cleanup_partials(output_dir: str):
    for p in Path(output_dir).glob("*.zip.part"):
        try:
            p.unlink()
        except Exception:
            pass

def _bundle_worker(args):
    (bundle_row_id, bundle_name, output_dir, source_dir, db_path,
     max_files, max_size) = args
    db = BundlerDB(db_path)
    tmp_path = os.path.join(output_dir, bundle_name + ".part")
    final_path = os.path.join(output_dir, bundle_name)

    try:
        db.mark_bundle_processing(bundle_row_id)
        files = db.files_for_bundle(bundle_row_id)
        file_count = 0
        with zipfile.ZipFile(tmp_path, 'w', compression=zipfile.ZIP_DEFLATED, allowZip64=True) as z:
            hashes = {}
            total_bytes = 0
            for fid, src, sz in files:
                if not os.path.exists(src):
                    raise FileNotFoundError(f"Missing source file: {src}")
                arc = os.path.relpath(src, source_dir)
                sha = _stream_file_into_zip(z, arc, src)
                hashes[fid] = sha
                file_count += 1
                total_bytes += sz
            if file_count > max_files:
                raise RuntimeError(f"Bundle exceeds file limit: {file_count} > {max_files}")
        zip_bytes = os.path.getsize(tmp_path)
        if zip_bytes > max_size:
            raise RuntimeError(f"Bundle exceeds size limit: {zip_bytes} > {max_size}")
        _deep_verify_sha256(tmp_path, source_dir, files, hashes)
        _atomic_zip_write(tmp_path, final_path)
        for fid, _, _ in files:
            db.mark_file_done(fid, hashes[fid])
        db.mark_bundle_done(bundle_row_id)
        return True, (bundle_name, file_count, zip_bytes)
    except Exception as e:
        try:
            db.mark_bundle_failed(bundle_row_id, str(e))
        finally:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
        return False, (bundle_name, str(e))

def status_cmd(db: BundlerDB, output_dir: str):
    _cleanup_partials(output_dir)
    print(db.summary())

def plan_cmd(db: BundlerDB, source_dir: str, output_dir: str, max_files: int, max_size: int):
    scan_and_index(db, source_dir)
    bundles = greedy_plan(db, max_files, max_size, output_dir)
    if not bundles:
        print("No new files to plan.")
        return
    print(f"Planned {len(bundles)} bundles:")
    for b in bundles[:10]:
        print(f"  {b.name}  files={len(b.files)} size≈{b.total_size} bytes")
    if len(bundles) > 10:
        print(f"  ... (+{len(bundles)-10} more)")

def run_cmd(db: BundlerDB, source_dir: str, output_dir: str, workers: int, max_files: int, max_size: int):
    _cleanup_partials(output_dir)
    pend = db.pending_bundles()
    fail = db.failed_bundles()
    if not pend and not fail:
        scan_and_index(db, source_dir)
        greedy_plan(db, max_files, max_size, output_dir)

    pending = db.pending_bundles() + db.failed_bundles()
    if not pending:
        print("Nothing to do.")
        print(db.summary())
        return

    tasks = [(bid, name, output_dir, source_dir, db.db_path, max_files, max_size) for (bid, name) in pending]

    original_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        with Pool(processes=workers) as pool:
            signal.signal(signal.SIGINT, original_sigint)
            for ok, info in pool.imap_unordered(_bundle_worker, tasks):
                if ok:
                    name, count, bytesz = info
                    print(f"[DONE] {name} files={count} size={bytesz} bytes")
                else:
                    name, err = info
                    print(f"[FAIL] {name}: {err}")
    finally:
        signal.signal(signal.SIGINT, original_sigint)

    print(db.summary())

def verify_cmd(db: BundlerDB, source_dir: str, output_dir: str):
    """Re-verify all done bundles by reading ZIP entries and recomputing SHA256."""
    done = db.all_done_bundles()
    if not done:
        print("No completed bundles to verify.")
        return
    errors = 0
    for bid, name in done:
        zip_path = os.path.join(output_dir, name)
        if not os.path.exists(zip_path):
            print(f"[MISS] {name} not found on disk")
            errors += 1
            continue
        try:
            files = db.files_for_bundle(bid)
            with zipfile.ZipFile(zip_path, 'r') as z:
                bad = z.testzip()
                if bad is not None:
                    print(f"[CRC FAIL] {name}: entry {bad}")
                    errors += 1
                    continue
                for fid, src, _ in files:
                    arc = os.path.relpath(src, source_dir)
                    h = hashlib.sha256()
                    with z.open(arc) as f:
                        while True:
                            chunk = f.read(CHUNK)
                            if not chunk: break
                            h.update(chunk)
                    cur = db.conn.cursor()
                    row = cur.execute("SELECT hash FROM files WHERE id=?", (fid,)).fetchone()
                    exp = row[0] if row else None
                    if h.hexdigest() != exp:
                        print(f"[SHA FAIL] {name}: {arc}")
                        errors += 1
        except Exception as e:
            print(f"[ERROR] {name}: {e}")
            errors += 1
    if errors == 0:
        print("All done bundles passed CRC + SHA256 verification.")
    else:
        print(f"Verification completed with {errors} error(s).")

def main():
    ap = argparse.ArgumentParser(description="ZIP bundler with strong SHA256 verification, atomic writes, and resume.")
    ap.add_argument("--source", required=True, help="Directory containing files to bundle")
    ap.add_argument("--output", required=True, help="Directory to write ZIP bundles")
    ap.add_argument("--db", default=None, help="Path to SQLite DB (default: <output>/bundler.db)")
    ap.add_argument("--workers", type=int, default=max(1, cpu_count() - 1), help="Parallel workers (default: CPU-1)")
    ap.add_argument("--max-files", type=int, default=DEFAULT_MAX_FILES, help="Max files per ZIP (default: 10,000)")
    ap.add_argument("--max-size-gb", type=float, default=DEFAULT_MAX_SIZE_BYTES / 1_000_000_000, help="Max ZIP size in decimal GB (default: 1.0)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="Show status and exit")
    sub.add_parser("plan", help="Scan source, plan bundles, and exit")
    sub.add_parser("run", help="Bundle all pending/failed bundles now")
    sub.add_parser("verify", help="Re-verify all completed bundles")

    args = ap.parse_args()
    db_path = args.db or os.path.join(args.output, "bundler.db")
    db = BundlerDB(db_path)
    max_size = int(args.max_size_gb * 1_000_000_000)

    if args.cmd == "status":
        status_cmd(db, args.output)
    elif args.cmd == "plan":
        plan_cmd(db, args.source, args.output, args.max_files, max_size)
    elif args.cmd == "run":
        run_cmd(db, args.source, args.output, args.workers, args.max_files, max_size)
    elif args.cmd == "verify":
        verify_cmd(db, args.source, args.output)
    else:
        raise SystemExit(2)

if __name__ == "__main__":
    main()
