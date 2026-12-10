#!/usr/bin/env python3
"""T3Pet bridge — streams T3 Code thread statuses over SSH.

The Mac panel runs it as `ssh <host> python3 - stream`, feeding this file on stdin,
so nothing is installed on the server. It reads T3 Code's state database READ-ONLY
and prints one JSON snapshot per line: on every change, and every 20 s as a heartbeat.

  python3 bridge.py stream   # what the panel runs
  python3 bridge.py test     # print what the panel would get
Stdlib only.
"""
import glob, hashlib, json, os, socket, sqlite3, sys, time

HOME = os.path.expanduser("~")
POLL_S = 1.0
HEARTBEAT_S = 20

SQL = """
SELECT
  t.thread_id,
  t.title,
  COALESCE(p.title, ''),
  json_extract(t.payload_json, '$.lastVisitedAt'),
  (SELECT r.kind FROM orchestration_v2_projection_runtime_requests r
     WHERE r.thread_id = t.thread_id AND r.status IN ('pending','waiting') LIMIT 1),
  CASE WHEN EXISTS (SELECT 1 FROM orchestration_v2_projection_runs r WHERE r.thread_id = t.thread_id)
    THEN EXISTS (SELECT 1 FROM orchestration_v2_projection_runs r
                   WHERE r.thread_id = t.thread_id
                     AND r.status IN ('preparing','queued','starting','running','waiting'))
    ELSE EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_turns pt
                   WHERE pt.thread_id = t.thread_id AND pt.completed_at IS NULL
                     AND pt.status IN ('pending','starting','running','waiting'))
  END,
  COALESCE(
    (SELECT r.status || '|' || COALESCE(r.completed_at, '') FROM orchestration_v2_projection_runs r
       WHERE r.thread_id = t.thread_id ORDER BY r.ordinal DESC LIMIT 1),
    (SELECT pt.status || '|' || pt.completed_at FROM orchestration_v2_projection_provider_turns pt
       WHERE pt.thread_id = t.thread_id AND pt.completed_at IS NOT NULL
       ORDER BY pt.completed_at DESC LIMIT 1)),
  t.updated_at,
  (EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items ti
             WHERE ti.thread_id = t.thread_id AND ti.type IN ('subagent','dynamic_tool')
               AND ti.status IN ('pending','running','waiting'))
   OR EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_threads pth,
                     json_each(pth.payload_json, '$.pendingBackgroundTasks') j
             WHERE pth.thread_id = t.thread_id
               AND (t.active_provider_thread_id IS NULL OR pth.provider_thread_id = t.active_provider_thread_id)
               AND (json_extract(j.value, '$.kind') IN ('subagent','background_task')
                    OR json_extract(j.value, '$.awaited') = 1))),
  CASE WHEN json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
       THEN json_extract(t.payload_json, '$.lineage.parentThreadId')
       ELSE json_extract(t.payload_json, '$.delegatedFrom.threadId') END
FROM orchestration_v2_projection_threads t
LEFT JOIN projection_projects p ON p.project_id = t.project_id
WHERE t.deleted_at IS NULL AND t.archived_at IS NULL
ORDER BY t.updated_at DESC
LIMIT 60
"""


def find_db():
    cands = []
    env = os.environ.get("T3CODE_STATE_DIR") or os.environ.get("T3CODE_HOME")
    if env:
        cands += glob.glob(os.path.join(os.path.expanduser(env), "**", "statev2.sqlite"), recursive=True)
    cands += glob.glob(os.path.join(HOME, ".t3", "userdata", "statev2.sqlite"))
    cands += glob.glob(os.path.join(HOME, ".t3*", "**", "statev2.sqlite"), recursive=True)
    cands += glob.glob(os.path.join(HOME, ".config", "t3*", "**", "statev2.sqlite"), recursive=True)
    cands += glob.glob(os.path.join(HOME, ".local", "share", "t3*", "**", "statev2.sqlite"), recursive=True)
    cands = [c for c in set(cands) if os.path.isfile(c)]
    return max(cands, key=os.path.getmtime) if cands else None


def env_id(db_path):
    """T3's environment id — lets the Mac open a thread via t3code://threads/<env>/<thread>."""
    if not db_path:
        return ""
    try:
        with open(os.path.join(os.path.dirname(db_path), "environment-id")) as f:
            return f.read().strip()
    except OSError:
        return ""


def read_threads(db_path):
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=1.0)
    try:
        rows = con.execute(SQL).fetchall()
    finally:
        con.close()
    out = []
    for tid, title, project, visited, req_kind, working, last, updated, background, parent in rows:
        state, detail, finished = "idle", "", None
        if req_kind:
            state = "attention"
            detail = "awaiting reply" if req_kind == "user_input" else "awaiting approval"
        elif working:
            state, detail = "working", "working"
        elif background:
            # run finished but it is waiting on a subagent / background task (T3 shows "Waiting")
            state, detail = "working", "waiting for subagent"
        elif last:
            status, _, at = last.partition("|")
            if at and at > (visited or ""):
                if status == "completed":
                    state, detail, finished = "done", "done", at
                elif status in ("failed", "interrupted"):
                    state, detail, finished = "error", "error", at
        out.append({
            "i": tid, "t": (title or "")[:70], "p": (project or "")[:40],
            "s": state, "d": detail, "f": finished, "u": updated or "",
            "pa": parent or "",
        })
    busy = [t for t in out if t["s"] != "idle"]
    idle = [t for t in out if t["s"] == "idle"][:10]
    return busy + idle


def make_payload(threads, err=None, env=""):
    payload = {"v": 1, "h": socket.gethostname(), "e": env, "ts": int(time.time()), "threads": threads}
    if err:
        payload["err"] = err
    return payload


def snapshot(db):
    """(threads, err, db) — db is None again after an error so it gets looked up afresh."""
    if db is None or not os.path.exists(db):
        db = find_db()
    if not db:
        return [], "no-db", None
    try:
        return read_threads(db), None, db
    except sqlite3.Error as e:
        return [], "db: %s" % e, None


def stream():
    db, last_sig, last_out = None, None, 0.0
    while True:
        now = time.time()
        threads, err, db = snapshot(db)
        active = sorted((t["i"], t["s"], t["d"], t["f"] or "", t["t"], t["p"], t["pa"])
                        for t in threads if t["s"] != "idle")
        idle = sorted((t["i"], t["t"], t["p"]) for t in threads if t["s"] == "idle")
        sig = hashlib.sha256(json.dumps([active, idle, err]).encode()).hexdigest()
        if sig != last_sig or now - last_out >= HEARTBEAT_S:
            try:
                sys.stdout.write(json.dumps(make_payload(threads, err, env_id(db)), ensure_ascii=False) + "\n")
                sys.stdout.flush()
            except (BrokenPipeError, OSError):
                return  # the panel / SSH connection is gone
            last_sig, last_out = sig, now
        time.sleep(POLL_S)


def test():
    threads, err, db = snapshot(None)
    print("db:", db, "| error:" if err else "", err or "")
    for t in threads:
        print(" ", t["s"].ljust(9), t["t"], "—", t["p"], ("(parent %s)" % t["pa"][:8]) if t["pa"] else "")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stream"
    if cmd == "stream":
        try:
            stream()
        except KeyboardInterrupt:
            pass
    elif cmd == "test":
        test()
    else:
        print(__doc__)
        sys.exit(2)
