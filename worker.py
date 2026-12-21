"""SQLite outbox. Delivery is at least once. One configured destination per worker."""
import argparse
from contextlib import closing
import json
import os
import sqlite3
import time
from urllib.request import Request, urlopen
from uuid import uuid4


class Queue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = path, clock
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    event TEXT PRIMARY KEY, payload TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'queued',
                    due REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    lease TEXT, last_error TEXT
                );
                CREATE INDEX IF NOT EXISTS schedule ON jobs(state, due);
            """)

    def enqueue(self, event, payload, delay=0):
        if not event or delay < 0:
            raise ValueError("Invalid event or delay")
        data = json.dumps(payload, sort_keys=True, allow_nan=False)
        with closing(sqlite3.connect(self.path)) as db, db:
            result = db.execute("INSERT INTO jobs(event,payload,due) VALUES(?,?,?) "
                                "ON CONFLICT(event) DO NOTHING", (event,data,self.clock()+delay))
            if not result.rowcount:
                stored = db.execute("SELECT payload FROM jobs WHERE event=?", (event,)).fetchone()
                if stored[0] != data:
                    raise ValueError("Conflicting event ID")
            return bool(result.rowcount)

    def claim(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            db.execute("UPDATE jobs SET state='failed',lease=NULL WHERE state='running' "
                       "AND due<=? AND attempts>=4",(now,))
            row = db.execute("SELECT event,payload,attempts FROM jobs WHERE "
                             "state IN ('queued','running') AND due<=? ORDER BY due,rowid LIMIT 1",
                             (now,)).fetchone()
            if row is None:
                return None
            event, data, attempts = row
            lease = uuid4().hex
            db.execute("UPDATE jobs SET state='running',lease=?,due=?,attempts=attempts+1 "
                       "WHERE event=?", (lease,now+30,event))
            return event, data, attempts+1, lease

    def finish(self, job, error=None):
        event, _, attempt, lease = job
        state = 'done' if not error else 'failed' if attempt >= 4 else 'queued'
        due = self.clock() + 2**attempt
        with closing(sqlite3.connect(self.path)) as db, db:
            result = db.execute("UPDATE jobs SET state=?,due=?,lease=NULL,last_error=? "
                                "WHERE event=? AND lease=?", (state,due,error,event,lease))
            return state if result.rowcount else 'stale'

    def tick(self, deliver):
        job = self.claim()
        if not job:
            return 'idle'
        try:
            deliver(job[0],job[1])
        except OSError as error:
            return self.finish(job,type(error).__name__)
        return self.finish(job)


def webhook(url):
    if not url.startswith("https://"):
        raise ValueError("Set WEBHOOK_URL to a trusted HTTPS endpoint")

    def deliver(event, payload):
        req = Request(url, data=payload.encode(), headers={
            "Content-Type":"application/json","Idempotency-Key":event})
        with urlopen(req, timeout=8) as res:
            if not 200 <= res.status < 300:
                raise OSError("Unexpected webhook response")
    return deliver


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["add","work","status"])
    parser.add_argument("--id")
    parser.add_argument("--data", default="{}")
    parser.add_argument("--delay",type=int,default=0)
    parser.add_argument("--send",action="store_true")
    args = parser.parse_args()
    queue = Queue("queue.sqlite" if args.send else "preview.sqlite")
    if args.command == "add":
        print(queue.enqueue(args.id,json.loads(args.data),args.delay))
    elif args.command == "work":
        sender = webhook(os.environ.get("WEBHOOK_URL","")) if args.send else print
        while True:
            result = queue.tick(sender)
            if result == "idle":
                time.sleep(1)
            else:
                print(result,flush=True)
    else:
        with closing(sqlite3.connect(queue.path)) as conn:
            for row in conn.execute("SELECT event,state,attempts,last_error FROM jobs"):
                print(row)
