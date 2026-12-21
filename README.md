# Durable workflow engine

A small Python and SQLite queue with delayed delivery, retry backoff, worker leases and an optional HTTPS webhook. Python 3.11+ with no packages required.

## Rehearse a delivery

In one terminal run the worker. Stop it with Ctrl+C.

```sh
python3 worker.py work
```

In another terminal in the same directory run:

```sh
python3 worker.py add --id ticket-42 --data '{"status":"resolved"}' --delay 3
python3 worker.py status
python3 -m unittest -v
```

The preview worker prints the payload and marks the job done. It uses preview.sqlite. Duplicate IDs with different content are rejected.

## How recovery works

A worker claims a due job inside a SQLite write transaction and releases the lock before delivery. The lease lasts 30 seconds. Expired jobs can be reclaimed. A stale worker cannot acknowledge another worker’s lease. Delivery errors retry after 2, 4 and 8 seconds, then move to failed after the fourth attempt.

## HTTPS integration

Only use a trusted receiver you control. Set WEBHOOK_URL in the worker environment. Use --send on add, work and status to select the separate queue.sqlite database. The worker posts JSON and includes the event ID as an Idempotency-Key header. A receiver must deduplicate that key. A crash after delivery but before acknowledgement can cause repeat delivery.

This prototype has no administrative UI, signing layer or automated dead-letter replay. Use fictional payloads. No webhook is needed for the [tests](test_worker.py).
