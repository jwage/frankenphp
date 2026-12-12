# Async workers: serve N requests from one worker thread while PHP waits for IO

*Experimental, depends on PHP core hooks that are not in any PHP release.*

## Problem

A FrankenPHP worker thread serves one request at a time. For a typical web
request that spends most of its time waiting (a database query, an HTTP call)
the thread is idle for most of the request, so throughput is bounded by
`threads / request time` and scales only with more threads and more memory:
with a 20 ms wait, 14 worker threads serve about 670 requests per second.

## Proposal

A worker option, `concurrency N`: one worker thread runs up to N requests at
once, each in its own fiber. When PHP would block (a stream read or write, a
PDO/pgsql wait, `sleep()`), the thread switches to another request instead.

```caddyfile
frankenphp {
	worker /app/public/worker.php {
		num 4
		concurrency 32
	}
}
```

Classic mode and plain workers (`concurrency` 1, the default) do not change.

## What it needs from PHP

A small set of hooks in core (php-src branch `fpm-worker-async`): a
`php_io_wait_handler` that blocking waits go through, `php_request_state_ops`
for modules to save and restore the state of a request that is set aside, and
`php_request_reset` for what a request leaves behind. FrankenPHP compiles the
feature only when `php_offload.h` exists, and refuses to start with
`concurrency` above 1 on a PHP without the hooks (the error names them).

## Design in short

- A per-thread scheduler (C) owns N slots, each a fiber with the state of one
  request. It polls the descriptors the fibers wait for, plus two pipes fed by Go.
- Go hands requests to a thread through a queue and a wake-up pipe. A feeder
  goroutine holds one token per free slot, so a thread never has more requests
  than slots and the worker dispatches to it like to an idle thread.
- The SAPI callbacks find "their" request through the thread's current
  context, which the scheduler switches together with the fiber.
- The request body is read, and the response written, by goroutines: a slow
  client stalls its own request, not the thread (256 KB of response is queued
  per request at most).
- State of a request set aside (superglobals, output buffers, headers, error
  handlers, `ini_set()` values, shutdown functions, ...) is saved and restored
  on every switch, so overlapping requests do not see each other.
- An exception the handler does not catch ends that request only. A fatal
  error restarts the worker script: requests running finish, requests that
  arrive meanwhile are served by the restarted script.

The worker script must not share mutable application state between requests
that overlap: the benchmark uses a pool of booted kernels, one per request in
flight (static properties and `$_ENV` are shared).

## Results

Symfony 7 page (Twig, Postgres `pg_sleep`), 14 cores shared with the load
generator and database, `wrk -t4 -c128`, requests per second. Hosts are noisy:
runs of the same row differ by 5 to 25 percent, read the rows as bands.

| server | wait 20 ms | wait 1 ms |
|---|---:|---:|
| FrankenPHP classic, 48 threads | CLASSIC20 | CLASSIC1 |
| FrankenPHP worker, 14 threads | about 670 | about 5,700 |
| FrankenPHP worker, 48 threads | about 2,320 | |
| FrankenPHP async, 4 threads x 32 | about 5,500 | about 15,500 |
| FPM async worker, 4 processes x 32 | about 5,400 | |
| FPM async worker, 14 x 16 | about 5,800 | about 18,000 |
| ReactPHP with the IO hook, 14 | about 5,900 | about 20,000 |

At 20 ms the machine is the limit: 4 threads serve what 48 worker threads do,
in 150 MB instead of 175 MB at 48 threads and 5 times the throughput of 14.
At 1 ms the PHP threads are 85 to 90 percent busy (4 threads), CPU per request
is the same as FPM async and ReactPHP (about 0.3 ms), the remaining gap to them
is not explained by Go or cgo overhead.

## Limits and open questions

- Only waits that go through the hook yield. CPU work and a blocking C library
  call still hold the thread, and every request on it.
- Status and headers are written on the PHP thread (cheap, but not queued).
- Memory per request in flight is a kernel (`kernel-pool.php`), about the
  heap of one booted application.
- PHP side: the hooks need to be accepted upstream (or maintained as a patch).
  Nothing here works on a PHP without them.
- Windows is not supported.
