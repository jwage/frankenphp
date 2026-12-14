# Async worker mode (experimental, local branch)

Status: experiment on branch `async-worker-mode`. Not for upstream as is. It
needs a PHP build that carries the IO provider API of the php-src branch
`fpm-async` of `jwage/php-src` (continuing php/php-src PR 23997:
`php_io_hooks.h`, `php_io_hooks_ext.h`, the request context
`php_request_context_*` and the worker lifecycle `php_worker_*`, see
`sapi/fpm/docs/IO-HOOK.md` and `REQUEST-CONTEXT.md` there). On a PHP without
those symbols the async code is not compiled in (`FRANKENPHP_ASYNC`, below) and
nothing changes.

## Goal

One worker thread serves up to N requests at the same time. While a request
waits for IO that goes through the IO provider (a Postgres query, `sleep`, a curl or
stream socket call) the thread runs another request. The application code does
not change; the worker script picks a request's own state, see "Isolation".

```
worker /app/worker.php {
    num 4
    concurrency 32     # up to 32 requests per thread, 128 in all
}
```

`concurrency` absent or `1` is today's worker mode, byte for byte: none of the
code below runs.

## Request flow

```
Go (net/http, one goroutine per request)             PHP thread (C)
--------------------------------------------         -------------------------------------
worker.handleRequest(fc)                              frankenphp_handle_request($fn)   [async]
  thread.requestChan <- fc   (feeder is waiting)        loop:
                                                          poll(wake fd, fds of parked fibers)
feeder goroutine (one per async thread)                   wake fd readable:
  token <- sem            (a free slot exists)              go_frankenphp_async_next(slot) -> fc
  fc <- requestChan | worker.requestChan | drain            start fiber: request startup, $fn()
  queue.push(fc); write(wake pipe)                        fiber waits (provider run()):
                                                            park request state, switch to scheduler
<-fc.done                                                 fds ready / deadline:
                                                            unpark state, switch into the fiber
go_frankenphp_async_finish  (C, request over)             fiber done: request shutdown,
  fc.closeContext() -> fc.done closed                       go_frankenphp_async_finish(slot)
  sem release                                             return true to the script loop
```

### Handing requests to a thread parked in poll()

A thread that sleeps in `poll()` cannot also receive from a Go channel. The Go
side therefore owns a pipe per async thread (a pipe, not an eventfd, so it also
builds on macOS). The scheduler polls its read end next to the descriptors of
the suspended fibers.

A *feeder goroutine* per async thread keeps the existing dispatch rules intact.
It holds one token per free slot (a semaphore of size N). With a token it blocks
on exactly what a plain worker thread blocks on in `waitForWorkerRequest`:
`thread.requestChan`, `worker.requestChan` and `drainChan`. So
`worker.handleRequest` needs no change for dispatch: its non-blocking send to
`thread.requestChan` succeeds only when the feeder is waiting, that is when the
thread has a free slot, and the queue plus scaling path through
`worker.requestChan` works as before. A request received by the feeder goes into
a mutex-protected queue and one byte into the wake pipe. The scheduler drains
the pipe and asks `go_frankenphp_async_next` for requests while it has free
slots. A token goes back when the request finishes.

Threads of an async worker are filled in turn (a rotating start index) so that
CPU work spreads over the threads.

### Per request context on the Go side

All SAPI callbacks (`go_ub_write`, `go_write_headers`, `go_read_post`, ...) find
their request through `thread.handler.frankenPHPContext()`. An async worker
thread keeps `slots[]` of contexts and the C scheduler calls
`go_frankenphp_async_activate(thread, slot)` before it switches into a fiber and
`..._activate(thread, -1)` when it switches out. Only one fiber runs at a time,
so the existing single pointer (`workerFrankenPHPContext`) is all that is
needed; the activate call just assigns it.

Memory pinned for C (`thread.Pin`) is released by `Unpin()` at the start of the
next request in a plain worker. With overlapping requests that would free
memory still in use, so in async mode `Pin` goes to a pinner owned by the
request's context and is released when that request finishes.

## The PHP side (`frankenphp_async.c`)

A port of the scheduler in `sapi/fpm/fpm/fpm_worker.c` (`fpm_async_*`), with the
FastCGI accept replaced by the wake pipe. It does not know what request state
is: `php_request_context_suspend()` and `_resume()` (one context per slot) move
all of it, `php_worker_request_begin()`, `_end()` and `_cleanup()` do what a
worker needs around a request, and `php_worker_boot_done()` records the state a
request starts from. The only state FrankenPHP keeps itself, the env tables, is
one `php_request_state_ops` entry (`frankenphp.env`, in `frankenphp.c`).

- An IO provider for each worker thread: `fa_io_run()` registered with
  `php_io_hooks_ext_register()` when the thread's scheduler starts (`FG(io_hooks)`
  is per thread; a provider another owner installed first is not replaced, and the
  worker script gets an Error instead of running requests side by side). It parks
  the running request for a poll, timer, `Any`, or a read, write, accept or
  connect that would block, and answers Unsupported (the core waits itself,
  blocking) where a fiber switch is not allowed, outside a request of the
  scheduler, and for files, fsync and name lookups. A request being torn down
  gets a cancelled wait with the unwind exception of `exit()` pending, never a
  bailout. `php_request_context_set_idle()` for the unbound state is set once,
  before the PHP threads start, and only when some worker has `concurrency > 1`.
- One slot per request in flight: a `zend_fiber_context`, a
  `php_request_context` that holds the request's state while it is set aside,
  and an execution time budget.
- The fiber entry point runs the same request startup a plain worker runs
  (`frankenphp_update_request_context()`, `sapi_activate()`, output activation,
  superglobal import) and calls the handler. When the callable returns it runs
  the request shutdown (`php_worker_request_end()`: shutdown functions, output flush, the modules'
  resets; then `sapi_deactivate()` and `php_worker_request_cleanup()`) and reports the request finished to Go.
- Between requests the worker script's own context sits in an activated but
  detached ("unbound") state, as in FPM: the scheduler can run user code there
  (the loop body of the script) without touching a request.
- `frankenphp_handle_request()` in async mode runs the loop until *one* request
  completed and returns `true`, so the script's `while (frankenphp_handle_request(...)) { ... }`
  keeps its shape. It returns `false` when the thread is draining and nothing is
  in flight.
- `max_execution_time` counts the time a request ran, not the time it waited
  (per slice, as in FPM). `max_requests` stops accepting, finishes what is in
  flight, then reboots the thread as a plain worker does.
- An uncaught exception ends that request (500) and nothing else. A fatal
  error ends that request (500) and makes the thread stop accepting; the others
  of the thread finish, requests that arrive meanwhile are handed to the worker
  again, then the worker script restarts. Requests of other threads are
  unaffected.

### Differences to a plain worker

- Shutdown functions registered by a request run when that request ends (as in
  FPM worker mode), not when the worker script ends.
- `frankenphp_handle_request()` returns after *each* completed request while
  others may still be running.
- There is no `$_ENV` per request; `$_ENV` stays shared as before.

## Isolation

Requests of one thread share every class, function, static property, constant,
and every object the worker script holds. A framework kernel is not safe for
overlapping requests as it is (Symfony's `RequestStack` and Doctrine's unit of
work are shared, see `ISOLATION.md` in the php-src branch). The worker script
decides: the benchmark script keeps a pool of booted kernels and gives each
request its own for its whole life (`testdata/async/kernel-pool.php`, same idea
as `reactphp-experiment/symfony-kernel-per-slot.php`).

## What yields and what does not

Only waits that go through the IO provider yield: see `BLOCKING-IO.md` in the php-src
branch. In particular, in this SAPI:

- reading a request body and writing the response go through goroutines and
  yield (see "Request body and response (as built)" below); status and headers
  are written on the thread,
- CPU work does not yield,
- calls into libraries that do their own IO and do not use the IO provider block.

## Tests (Go, `async_test.go`)

- N overlapping requests with a `usleep()` wait finish in about one wait,
- request isolation of superglobals and output,
- one request that throws or dies does not end the others,
- graceful `Shutdown()` with requests in flight.

## Build and flags

`frankenphp_async.c` is compiled when the IO provider API exists; the check is
done in the C header with `__has_include(<php_io_hooks_ext.h>)` (and `<php_worker.h>`). Without it
`concurrency > 1` is rejected at startup with a clear error.

## As built: differences found while implementing

- A request becomes the thread's current Go context only when the scheduler
  switches to it (`go_frankenphp_async_activate`), not when the feeder hands it
  over: activating at hand-over made the SAPI read the body of a request that
  was not yet bound (empty `php://input`, `$_POST`).
- The build links against the PHP shared library; Go's cgo cache does not
  notice a changed PHP header, so after rebuilding PHP run `go clean -cache`
  (a stale object file crashed the server under load).
- Several threads run the scheduler, so the PHP build must keep its boot state
  thread-local under ZTS (the boot state of `php_request_context.c`, the SPL
  autoloader snapshot, ...) and lock the offload pipe cache; the php-src branch
  does since commit 47a5b92f6b. Before that, 2 async threads under load
  corrupted the heap.

## Request body and response (as built)

A request of an async worker thread has an `asyncIO` (asyncio.go):

- The body is read by a goroutine: `read_post` asks Go for the next chunk, and
  when it is not there yet the fiber waits (`fa_io_wait`) until the goroutine
  reports it. The goroutine loop is `go_read_post`'s, with the same idle
  timeout and size limit handling.
- The response is queued: `ub_write` copies the bytes into a queue that a
  per-request writer goroutine writes to the `ResponseWriter` (small writes are
  coalesced). When more than 256 KB are queued the fiber waits until the client
  has taken some. Headers are still written on the thread, in order before any
  data; flush is a queued operation.
- Closing the response (`fastcgi_finish_request()` or the end of the request)
  is queued behind the data, and the writer goroutine closes the context, so the
  thread never waits for the client to read the end of the response.
- Both goroutines tell the scheduler through a second pipe (`event_fd`) and a
  list of slots, polled with the descriptors of the fibers; a woken fiber
  re-checks its condition, so a spurious or stale wake-up is harmless.
- A request that cannot yield (a destructor, the end of the request, an abort)
  does not wait: writes are accepted beyond the limit and body reads block.
