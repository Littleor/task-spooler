#!/usr/bin/env python3
"""Activate a protocol upgrade only under a submission fence and an idle queue."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import time

def main():
    parser = argparse.ArgumentParser(__doc__)
    for name in ("candidate", "installed", "lock", "state-dir", "config"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--notification-config")
    parser.add_argument("--socket")
    parser.add_argument("--poll-seconds", type=float, default=15)
    args = parser.parse_args()
    root = Path(args.state_dir)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    def status(stage, **extra):
        temp = root / "activation.tmp"
        temp.write_text(json.dumps(dict(stage=stage, time=time.time(), **extra), indent=2))
        temp.replace(root / "activation.json")
    env = dict(os.environ)
    for key in ("TS_SOCKET", "TS_STATE_PATH", "TS_FEISHU_WEBHOOK"):
        env.pop(key, None)
    if args.socket:
        env["TS_SOCKET"] = args.socket
    lock = open(args.lock, "a")
    while True:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            status("waiting_for_clients")
            time.sleep(args.poll_seconds)
            continue
        jobs = json.loads(subprocess.check_output(
            [args.installed, "-M", "json"], env=env, timeout=15))
        active = [job for job in jobs if job["State"] not in ("finished", "skipped")]
        if active:
            fcntl.flock(lock, fcntl.LOCK_UN)
            status("waiting_for_idle", active_ids=[x["ID"] for x in active])
            time.sleep(args.poll_seconds)
            continue
        break
    # The launcher must hold this same lock shared around every shared-queue CLI.
    (root / "legacy_finished_jobs.json").write_text(json.dumps(jobs, indent=2))
    shutil.copy2(args.installed, root / "ts.previous")
    shutil.copy2(args.config, root / "queue.env.previous")
    next_id = max([job["ID"] for job in jobs], default=-1) + 1
    candidate_hash = hashlib.sha256(Path(args.candidate).read_bytes()).hexdigest()
    status("activating", next_id=next_id, candidate_sha256=candidate_hash)
    subprocess.run([args.installed, "-K"], env=env, check=True, timeout=15)
    socket = Path(args.socket or "/tmp/socket-ts." + str(os.getuid()))
    deadline = time.monotonic() + 60
    while socket.exists():
        if time.monotonic() > deadline:
            raise RuntimeError("Old daemon did not stop; binary left unchanged")
        time.sleep(.1)
    temp = Path(args.installed + ".pending")
    shutil.copy2(args.candidate, temp)
    temp.chmod(0o755)
    os.replace(temp, args.installed)
    config = Path(args.config)
    config.write_text("export TS_SLOTS=2\nexport TS_STATE_PATH=" +
                      shlex.quote(str(root / "queue.state")) +
                      "\nexport TS_JOBID_START=" + str(next_id) + "\n")
    config.chmod(0o600)
    parts = [". " + shlex.quote(str(config))]
    if args.notification_config:
        parts.append(". " + shlex.quote(args.notification_config))
    parts.append("exec " + shlex.quote(args.installed) + " -S")
    result = subprocess.check_output(["sh", "-c", "; ".join(parts)], env=env, timeout=15).decode().strip()
    if result != "2" or not (root / "queue.state").exists():
        raise RuntimeError("New daemon did not verify; inspect preserved backup")
    status("active", slots=2, next_id=next_id, candidate_sha256=candidate_hash)

if __name__ == "__main__":
    main()
