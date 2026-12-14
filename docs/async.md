---
title: Async workers
description: Serve several requests at once from one worker thread, while PHP waits for IO.
---

# Async workers (experimental)

A worker thread normally serves one request at a time, so a request that waits
for a database or an HTTP call leaves its thread idle. With `concurrency`, one
worker thread serves N requests at once: each runs in its own fiber, and when a
request would block in a PHP IO wait, the thread switches to another one.

```caddyfile
{
	frankenphp {
		worker /app/public/worker.php {
			num 4
			concurrency 64
		}
	}
}
```

## Requirements

- A ZTS PHP build with the IO provider API (`php_io_hooks.h`, `php_io_hooks_ext.h`:
  `php_io_hooks_ext_register()`) and the request context API
  (`php_request_context_*`, `php_worker_*`), as in the `fpm-async` branch of
  the PHP fork `jwage/php-src`, which continues the API of php/php-src pull
  request 23997. Without them FrankenPHP refuses to start with a `concurrency`
  above 1 and the error names the missing API.
- Not available on Windows.
- A worker script that does not share mutable state between requests that run
  together: keep one application kernel per request in flight (a pool of
  booted kernels), see `testdata/async/kernel-pool.php`.

Classic mode and plain workers (`concurrency` 1) are unchanged.

## What switches and what does not

A request yields only where PHP waits through the IO provider: stream reads and writes
(sockets, `stream_select`, `pgsql` and PDO pgsql waits, `sleep`, `usleep`, ...).
Reading the request body and writing the response do not block the thread
either: Go goroutines read the body and write the response, and a request that
waits for a slow client yields like any other wait. At most 256 KB of response
is queued per request before PHP waits for the client. CPU work and a blocking
C library call that does not go through the IO provider still block the thread, and
with it every request on it. Writing the HTTP status and headers, and the
1xx informational responses, still happen on the PHP thread. Do not read this
as "all PHP IO is non-blocking".

## Isolation

Each request has its own superglobals, output buffers, headers, error and
exception handlers, `ini_set()` values, shutdown functions, `mt_rand()` state
and so on, saved and restored on every switch. `$_ENV` and static properties
are shared.

An exception the handler does not catch ends that request with a 500 and
nothing else. A real fatal error (`E_ERROR`, `trigger_error(E_USER_ERROR)`,
memory exhaustion) can leave the application half way through something, so the
worker script is restarted: the requests already running finish, the ones that
arrive meanwhile are served by the restarted script, and only the request that
hit the error fails. A request that had been running while the fatal error
happened could in principle have seen state the failing one left behind in
static properties, which are shared.

`max_requests` restarts the thread after the limit once its requests are done.
Stopping FrankenPHP lets the requests in flight finish first.

See `DESIGN-async.md` for the design.
