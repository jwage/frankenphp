/* Async worker mode: one worker thread serves several requests at once, each
 * in its own fiber, and runs another while one waits for IO that goes through
 * the IO provider API of PHP (php_io_hooks.h): FrankenPHP registers a provider
 * for each async worker thread, whose run() parks the request.
 *
 * The request state is not handled here: php_request_context_suspend() and
 * _resume() move it in and out of the process, php_worker_*() do what a worker
 * needs around a request (php_request_context.h, php_worker.h of PHP). What is
 * left is the scheduler (the fibers, the wake pipe owned by the Go side) and
 * the state FrankenPHP itself keeps (the env tables, registered in
 * frankenphp.c). See DESIGN-async.md. */

#include "frankenphp.h"
#include "frankenphp_async.h"

#ifdef FRANKENPHP_ASYNC

#include <SAPI.h>
#include <Zend/zend_exceptions.h>
#include <Zend/zend_fibers.h>
#include <errno.h>
#include <php.h>
#include <php_io_hooks.h>
#include <php_io_hooks_ext.h>
#include <php_main.h>
#include <php_network.h>
#include <php_output.h>
#include <php_poll.h>
#include <php_request_context.h>
#include <php_worker.h>
#include <poll.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "_cgo_export.h"

#define FA_THREAD_LOCAL __thread

typedef struct {
  int index;
  bool active;
  bool done;
  bool bailed;
  /* the request ended with an exception its handler did not catch: the
   * request is reported and over, the application is fine */
  bool uncaught;
  bool aborting;
  bool blocked_logged;
  /* the request's own execution time: max_execution_time counts what it ran,
   * not what it waited */
  uint64_t slice_start;
  uint64_t executed;

  zend_fiber_context context;
  zend_fiber_context *resume_context;
  zend_fiber_context *caller;
  zend_fcall_info_cache fcc;
  zval params;
  zval retval;

  /* waiting for the goroutines that read its body or write its response */
  bool io_waiting;
  bool io_ready;

  /* what it is waiting for */
  struct pollfd *fds;
  unsigned int nfds;
  uint64_t deadline;
  int wait_result;

  /* the request's state while it is set aside */
  php_request_context *ctx;
} fa_slot;

static FA_THREAD_LOCAL struct {
  fa_slot *slots;
  int size;
  int active;
  fa_slot *current;
  int wake_fd;
  /* readable when the body or response IO of a request moved on */
  int event_fd;
  /* nothing new is accepted: the thread is shutting down or restarting */
  bool draining;
  /* a request ended badly, the worker script has to be restarted */
  bool restart;
  bool started;
  /* the state of a request that has not done anything is recorded, see
   * php_worker_boot_done() */
  bool baseline;
  bool others_in_flight;
} fa;

static zend_function fa_frame = {ZEND_INTERNAL_FUNCTION};

static uint64_t fa_now(void) {
  struct timespec now;

  clock_gettime(CLOCK_MONOTONIC, &now);
  return (uint64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

/* ------------------------------------------------------------------ */
/* the state between requests: the idle hooks of the request context   */

/* Enters the state between two requests: output and the SAPI are active but
 * belong to nobody, so that code the scheduler runs has somewhere to write.
 * Runs at the end of php_request_context_suspend(), and by hand where a
 * request ends. */
static void fa_unbind(void) {
  void *server_context = SG(server_context);

  php_output_activate();

  /* No client: keep sapi_activate() from reading a body or cookies. */
  SG(server_context) = NULL;
  SG(request_info).request_method = NULL;
  SG(request_info).query_string = NULL;
  SG(request_info).request_uri = NULL;
  SG(request_info).content_type = NULL;
  SG(request_info).content_length = 0;
  SG(request_info).cookie_data = NULL;
  /* what a request that is set aside owns is in its context: sapi_deactivate()
   * of the next one would free it, and the request again when it is back */
  SG(request_info).path_translated = NULL;
  SG(request_info).content_type_dup = NULL;
  SG(request_info).auth_user = NULL;
  SG(request_info).auth_password = NULL;
  SG(request_info).auth_digest = NULL;
  SG(request_info).request_body = NULL;
  sapi_activate();
  SG(request_info).no_headers = 1;
  SG(server_context) = server_context;
}

/* Leaves it, dropping whatever was produced while unbound. Runs at the start
 * of php_request_context_resume(), and by hand where a request starts. */
static void fa_leave_unbound(void) {
  zend_try { php_output_end_all(); }
  zend_end_try();
  php_output_deactivate();

  /* sapi_started is not set while unbound, so this does not touch a client */
  SG(sapi_started) = 0;
  SG(request_info).no_headers = 1;
  sapi_deactivate();
}

/* ------------------------------------------------------------------ */
/* the request's end                                                   */

static void fa_end_request(fa_slot *slot) {
  /* shutdown functions, output, the modules' resets, the request data */
  php_worker_request_end(fa.others_in_flight);
  /* with others in flight the next request starts from the state recorded
   * there, otherwise it is recorded again when it begins */
  fa.baseline = fa.others_in_flight;

  /* a shutdown function or destructor may have run out of memory */
  if (php_worker_ran_out_of_memory()) {
    fa.restart = true;
    php_worker_clear_out_of_memory();
  }

  zend_try {
    php_output_end_all();
    if (EG(exit_status) == 255 && !SG(headers_sent)) {
      SG(sapi_headers).http_response_code = 500;
    }
  }
  zend_end_try();

  zend_try { php_output_deactivate(); }
  zend_end_try();

  /* sapi_deactivate() drops the request body stream without closing it */
  php_stream *request_body = SG(request_info).request_body;

  /* sends the response */
  zend_try { sapi_deactivate(); }
  zend_end_try();

  if (request_body != NULL) {
    frankenphp_release_request_body(request_body);
  }
  frankenphp_free_request_context();
  frankenphp_env_release();

  zend_unset_timeout();
  /* the directives it changed, the memory limit, error_get_last() */
  php_worker_request_cleanup();
  (void)slot;
}

/* ------------------------------------------------------------------ */
/* suspending and resuming                                             */

/* Whether the running request can give way to another one */
static bool fa_can_yield(void) {
  fa_slot *slot = fa.current;

  return slot && !slot->aborting && !zend_fiber_switch_blocked() &&
         EG(current_fiber_context) != slot->caller;
}

/* ------------------------------------------------------------------ */
/* the IO provider of the thread                                       */

static short fa_poll_events(uint32_t events) {
  return (short)(((events & (PHP_POLL_READ | PHP_POLL_PROCESS | PHP_POLL_SIGNAL))
                      ? POLLIN
                      : 0) |
                 ((events & PHP_POLL_WRITE) ? POLLOUT : 0) |
                 ((events & PHP_POLL_PRI) ? POLLPRI : 0));
}

static uint32_t fa_revents(short revents) {
  return ((revents & POLLIN) ? PHP_POLL_READ : 0) |
         ((revents & POLLOUT) ? PHP_POLL_WRITE : 0) |
         ((revents & POLLPRI) ? PHP_POLL_PRI : 0) |
         ((revents & (POLLERR | POLLNVAL)) ? PHP_POLL_ERROR : 0) |
         ((revents & POLLHUP) ? PHP_POLL_HUP : 0);
}

/* The readiness an operation waits for, 0 for one that waits for time only or
 * that the provider does not wait for. A read, write, accept or connect gets
 * here when its call found that it would block: the wait is for the
 * descriptor, and the core tries the call again (Ready). */
static uint32_t fa_op_events(const php_io_op *op) {
  switch (op->type) {
  case PHP_IO_OP_POLL:
    return op->u.poll.events;
  case PHP_IO_OP_READ:
  case PHP_IO_OP_RECV:
  case PHP_IO_OP_ACCEPT:
  case PHP_IO_OP_WAITPID:
  case PHP_IO_OP_SIGWAIT:
    return PHP_POLL_READ;
  case PHP_IO_OP_WRITE:
  case PHP_IO_OP_SEND:
    return PHP_POLL_WRITE;
  case PHP_IO_OP_CONNECT:
    /* a connect that was not started is the core's to start */
    return (op->flags & PHP_IO_OP_F_CONNECT_STARTED) ? PHP_POLL_WRITE : 0;
  default:
    return 0;
  }
}

/* An Any whose members are all polls on a descriptor or timers */
static bool fa_any_members(const php_io_op *op) {
  for (uint32_t i = 0; i < op->u.any.n; i++) {
    const php_io_op *m = op->u.any.ops[i];

    if (m->type == PHP_IO_OP_TIMER) {
      continue;
    }
    if (m->type != PHP_IO_OP_POLL || m->fd == SOCK_ERR ||
        !fa_poll_events(m->u.poll.events)) {
      return false;
    }
  }
  return true;
}

/* The wait of a request that is being torn down fails with the unwind
 * exception of exit() pending: it runs destructors, no catch of the request
 * can take it, and every later wait of the request fails the same way. */
static zend_result fa_wait_cancelled(php_io_op_result *result) {
  if (!EG(exception)) {
    zend_throw_unwind_exit();
  }
  result->status = PHP_IO_CANCELLED;
  result->res = -1;
  result->error = ECANCELED;
  return FAILURE;
}

/* The provider's run(): parks the running request while the operation waits,
 * instead of blocking the thread. Answers Unsupported (the core waits itself,
 * blocking) where the request cannot give way: outside a request of this
 * scheduler, and where a fiber switch is not allowed (a destructor, the
 * garbage collector). Files, fsync and name lookups are the core's too. */
static zend_result fa_io_run(php_io_hooks *hooks, php_io_op *op,
                             php_io_op_result *result) {
  fa_slot *slot = fa.current;
  zend_fiber_transfer transfer = {0};
  php_io_op *single[1] = {op};
  php_io_op **members = single;
  uint32_t n_members = 1;
  bool is_any = op->type == PHP_IO_OP_ANY;

  (void)hooks;
  result->index = 0;
  result->res = 0;
  result->error = 0;

  switch (op->type) {
  case PHP_IO_OP_POLL:
  case PHP_IO_OP_READ:
  case PHP_IO_OP_RECV:
  case PHP_IO_OP_ACCEPT:
  case PHP_IO_OP_WRITE:
  case PHP_IO_OP_SEND:
  case PHP_IO_OP_CONNECT:
  case PHP_IO_OP_WAITPID:
  case PHP_IO_OP_SIGWAIT:
    if (op->fd == SOCK_ERR || !fa_poll_events(fa_op_events(op))) {
      result->status = PHP_IO_UNSUPPORTED;
      return SUCCESS;
    }
    break;
  case PHP_IO_OP_TIMER:
    break;
  case PHP_IO_OP_ANY:
    if (!fa_any_members(op)) {
      result->status = PHP_IO_UNSUPPORTED;
      return SUCCESS;
    }
    members = op->u.any.ops;
    n_members = op->u.any.n;
    break;
  default:
    result->status = PHP_IO_UNSUPPORTED;
    return SUCCESS;
  }

  if (slot && slot->aborting) {
    return fa_wait_cancelled(result);
  }
  if (!slot || zend_fiber_switch_blocked() ||
      EG(current_fiber_context) == slot->caller) {
    result->status = PHP_IO_UNSUPPORTED;
    return SUCCESS;
  }

  struct pollfd stack_fds[8];
  int stack_member_fd[8];
  struct pollfd *fds =
      n_members <= 8 ? stack_fds : safe_emalloc(n_members, sizeof(*fds), 0);
  int *member_fd = n_members <= 8
                       ? stack_member_fd
                       : safe_emalloc(n_members, sizeof(int), 0);
  unsigned int nfds = 0;

  for (uint32_t i = 0; i < n_members; i++) {
    const php_io_op *m = members[i];

    member_fd[i] = -1;
    if (m->type != PHP_IO_OP_TIMER) {
      fds[nfds].fd = m->fd;
      fds[nfds].events = fa_poll_events(fa_op_events(m));
      fds[nfds].revents = 0;
      member_fd[i] = (int)nfds++;
    }
  }

  int ready;

  for (;;) {
    /* the first of the deadlines of the members, now */
    int timeout_ms = -1;

    for (uint32_t i = 0; i < n_members; i++) {
      int ms = php_deadline_to_timeout_ms(&members[i]->deadline);

      if (ms >= 0 && (timeout_ms < 0 || ms < timeout_ms)) {
        timeout_ms = ms;
      }
    }

    if (timeout_ms == 0) {
      /* a non-blocking op, or a deadline that has passed: one look */
      ready = nfds ? poll(fds, nfds, 0) : 0;
      break;
    }

    for (unsigned int i = 0; i < nfds; i++) {
      fds[i].revents = 0;
    }
    slot->fds = fds;
    slot->nfds = nfds;
    slot->deadline = timeout_ms < 0 ? 0 : fa_now() + timeout_ms;
    slot->resume_context = EG(current_fiber_context);

    transfer.context = slot->caller;
    ZVAL_NULL(&transfer.value);
    zend_fiber_switch_context(&transfer);

    slot->fds = NULL;
    slot->nfds = 0;
    slot->deadline = 0;

    if (slot->aborting) {
      if (fds != stack_fds) {
        efree(fds);
        efree(member_fd);
      }
      return fa_wait_cancelled(result);
    }
    ready = slot->wait_result;
    if (ready != 0) {
      break;
    }
    /* nothing is ready: the deadline has passed, or the wakeup was early.
     * The deadlines are looked at again. */
  }

  if (ready < 0) {
    result->status = PHP_IO_DONE;
    result->res = -1;
    result->error = errno ? errno : EIO;
  } else if (is_any) {
    uint32_t n_results = 0;

    for (uint32_t i = 0; i < n_members; i++) {
      const php_io_op *m = members[i];
      php_io_op_result *r = &op->u.any.results[n_results];

      if (m->type == PHP_IO_OP_TIMER) {
        if (php_deadline_to_timeout_ms(&((php_io_op *)m)->deadline) == 0) {
          r->status = PHP_IO_DONE;
          r->index = i;
          r->res = 0;
          r->error = 0;
          n_results++;
        }
      } else if (fds[member_fd[i]].revents) {
        r->status = PHP_IO_DONE;
        r->index = i;
        r->res = fa_revents(fds[member_fd[i]].revents);
        r->error = 0;
        n_results++;
      }
    }
    op->u.any.n_results = n_results;
    result->status = PHP_IO_DONE;
  } else if (op->type == PHP_IO_OP_TIMER) {
    result->status = PHP_IO_DONE;
  } else if (ready == 0) {
    result->status = PHP_IO_TIMEOUT;
  } else {
    result->status = op->type == PHP_IO_OP_POLL ? PHP_IO_DONE : PHP_IO_READY;
    result->res = fa_revents(fds[0].revents);
  }

  if (fds != stack_fds) {
    efree(fds);
    efree(member_fd);
  }
  return SUCCESS;
}

static void fa_io_dtor(php_io_hooks *hooks) { (void)hooks; }

static bool fa_io_can_yield(php_io_hooks *hooks) {
  (void)hooks;
  return fa_can_yield();
}

static const php_io_hooks_ext_ops fa_io_ops = {
    .base = {.run = fa_io_run, .add = NULL, .remove = NULL, .dtor = fa_io_dtor},
    .can_yield = fa_io_can_yield,
    .owner = "frankenphp",
    .ext_flags = 0,
};

/* the provider of this thread (FG(io_hooks) is per thread) */
static FA_THREAD_LOCAL php_io_hooks fa_hooks;

/* Registers the provider on the calling worker thread. Another provider is
 * not replaced: two owners would each park the same request their own way. */
static bool fa_provider_install(void) {
  if (php_io_hooks_current() == &fa_hooks) {
    return true;
  }
  if (php_io_hooks_current() != NULL) {
    zend_throw_error(NULL,
                     "Requests cannot run side by side: the IO provider is "
                     "owned by %s, not by FrankenPHP",
                     php_io_hooks_owner() ? php_io_hooks_owner()
                                          : "another provider");
    return false;
  }
  fa_hooks.ops = &fa_io_ops.base;
  fa_hooks.flags = 0;
  return php_io_hooks_ext_register(&fa_hooks, &fa_io_ops) == SUCCESS;
}

static void fa_provider_uninstall(void) {
  if (php_io_hooks_current() == &fa_hooks) {
    php_io_hooks_ext_unregister();
  }
}

/* Waits for the goroutines that read the body and write the response */
static void fa_io_wait(void) {
  fa_slot *slot = fa.current;
  zend_fiber_transfer transfer = {0};

  slot->io_waiting = true;
  slot->io_ready = false;
  slot->nfds = 0;
  slot->deadline = 0;
  slot->resume_context = EG(current_fiber_context);

  transfer.context = slot->caller;
  ZVAL_NULL(&transfer.value);
  zend_fiber_switch_context(&transfer);

  if (slot->aborting) {
    zend_bailout();
  }
}

bool frankenphp_async_read_post(char *buffer, size_t count, size_t *read,
                                bool *too_large) {
  bool block = false;

  for (;;) {
    int status = go_frankenphp_async_read_post(frankenphp_thread_index(),
                                               buffer, count, read, too_large,
                                               block);

    if (status == 2) {
      return false;
    }
    if (status == 0) {
      return true;
    }
    if (fa_can_yield()) {
      fa_io_wait();
    } else {
      /* a destructor or the end of the request: wait here */
      block = true;
    }
  }
}

/* The response is queued for a goroutine: wait while the client does not take
 * it. At the end of the request there is nobody to give way to. */
void frankenphp_async_after_write(void) {
  while (fa_can_yield() &&
         go_frankenphp_async_write_blocked(frankenphp_thread_index())) {
    fa_io_wait();
  }
}

/* Binds the request to the engine: the part of php_request_startup() a plain
 * worker runs for each request. Returns false when there is nothing to run. */
static bool fa_begin(fa_slot *slot) {
  /* Use the default error handler while parsing the worker request */
  zval orig_user_error_handler;
  ZVAL_COPY_VALUE(&orig_user_error_handler, &EG(user_error_handler));
  ZVAL_UNDEF(&EG(user_error_handler));

  bool ok = true;

  frankenphp_update_request_context();

  zend_try {
    php_output_activate();

    PG(header_is_being_sent) = 0;
    PG(connection_status) = PHP_CONNECTION_NORMAL;

    /* this also applies the configuration of the request's host and directory */
    php_worker_request_begin();
    sapi_activate();

    if (PG(expose_php)) {
      sapi_add_header(SAPI_PHP_VERSION_HEADER,
                      sizeof(SAPI_PHP_VERSION_HEADER) - 1, 1);
    }

    if (PG(output_handler) && ZSTR_LEN(PG(output_handler))) {
      zval oh;

      ZVAL_STR(&oh, zend_string_dup(PG(output_handler), false));
      php_output_start_user(&oh, 0, PHP_OUTPUT_HANDLER_STDFLAGS);
      zval_ptr_dtor(&oh);
    } else if (PG(output_buffering)) {
      php_output_start_user(
          NULL, PG(output_buffering) > 1 ? PG(output_buffering) : 0,
          PHP_OUTPUT_HANDLER_STDFLAGS);
    } else if (PG(implicit_flush)) {
      php_output_set_implicit_flush(1);
    }

    php_worker_import_superglobals();
  }
  zend_catch { ok = false; }
  zend_end_try();

  ZVAL_COPY_VALUE(&EG(user_error_handler), &orig_user_error_handler);
  SG(sapi_started) = 1;

  if (!ok) {
    return false;
  }

  if (!fa.baseline) {
    bool started = false;

    /* a fatal error while the modules start (a session handler, say) must
     * not end the script under the requests that are in flight */
    zend_try {
      php_worker_boot_done();
      started = true;
    }
    zend_end_try();

    if (!started) {
      zend_unset_timeout();
      SG(sapi_headers).http_response_code = 500;
      fa.restart = true;
      return false;
    }
    fa.baseline = true;
  }

  /* A client going away must not unwind the worker script. */
  PG(ignore_user_abort) = 1;
  EG(exit_status) = 0;

  (void)slot;
  return true;
}

static ZEND_STACK_ALIGNED void fa_execute(zend_fiber_transfer *transfer) {
  fa_slot *slot = fa.current;
  zend_execute_data frame;

  EG(vm_stack) = NULL;

  zend_first_try {
    zend_vm_stack stack = zend_vm_stack_new_page(16 * 1024, NULL);

    EG(vm_stack) = stack;
    EG(vm_stack_top) = stack->top;
    EG(vm_stack_end) = stack->end;
    EG(vm_stack_page_size) = 16 * 1024;

    memset(&frame, 0, sizeof(frame));
    frame.func = &fa_frame;
    EG(current_execute_data) = &frame;
    EG(active_fiber) = NULL;
    EG(jit_trace_num) = 0;
#ifdef ZEND_CHECK_STACK_LIMIT
    EG(stack_base) = zend_fiber_stack_base(slot->context.stack);
    EG(stack_limit) = zend_fiber_stack_limit(slot->context.stack);
#endif

    if (fa_begin(slot)) {
      ZVAL_UNDEF(&slot->retval);
      if (EXPECTED(!go_is_context_done(frankenphp_thread_index()))) {
        zend_call_known_fcc(&slot->fcc, &slot->retval,
                            Z_ISUNDEF(slot->params) ? 0 : 1,
                            Z_ISUNDEF(slot->params) ? NULL : &slot->params,
                            NULL);
      }

      if (php_worker_ran_out_of_memory()) {
        zend_bailout();
      }

      zend_object *exception = php_worker_take_exception();
      if (exception) {
        slot->uncaught = true;
        zend_exception_error(exception, E_ERROR);
        zend_bailout();
      }
    }
  }
  zend_catch { slot->bailed = true; }
  zend_end_try();

  if (EG(vm_stack)) {
    zend_vm_stack_destroy();
  }

  slot->done = true;
  transfer->context = slot->caller;
  ZVAL_NULL(&transfer->value);
  transfer->flags = 0;
}

/* Moves the state of the running request into its context. The idle hook
 * (fa_unbind) runs at the end of the suspend. */
static void fa_park(fa_slot *slot) { php_request_context_suspend(slot->ctx); }

/* The idle hook (fa_leave_unbound) runs first, then the request is back. */
static void fa_unpark(fa_slot *slot) { php_request_context_resume(slot->ctx); }

/* Runs the request until it waits again or is done */
static void fa_switch_to(fa_slot *slot) {
  zend_fiber_transfer transfer = {0};

  slot->caller = EG(current_fiber_context);
  fa.current = slot;

  /* every slice, whatever max_input_time is: the timer counts what the
   * request ran, not what it waited */
  {
    zend_long limit = zend_ini_long_literal("max_execution_time");

    if (limit > 0) {
      zend_long left = limit * 1000 - (zend_long)slot->executed;

      /* one more second at least, the timer has that resolution */
      zend_set_timeout(left > 0 ? (left + 999) / 1000 : 1, 0);
    }
  }

  uint64_t slice = fa_now();
  slot->slice_start = slice;

  transfer.context = slot->resume_context;
  ZVAL_NULL(&transfer.value);
  zend_fiber_switch_context(&transfer);

  slot->executed += fa_now() - slice;
  zend_unset_timeout();
  fa.current = NULL;
}

/* Switches to a request and deals with how it came back. Returns true once it
 * is over. */
static bool fa_run(fa_slot *slot) {
  go_frankenphp_async_activate(frankenphp_thread_index(), slot->index);
  fa_switch_to(slot);

  if (!slot->done) {
    fa_park(slot);
    go_frankenphp_async_activate(frankenphp_thread_index(), -1);
    return false;
  }

  return true;
}

/* The request is over: sends what is left of its response and tells Go */
static void fa_finish(fa_slot *slot) {
  uintptr_t thread = frankenphp_thread_index();
  zval *retval = &slot->retval;

  slot->active = false;
  fa.active--;
  zend_fcc_dtor(&slot->fcc);
  zval_ptr_dtor(&slot->params);
  ZVAL_UNDEF(&slot->params);

  if (slot->bailed && !SG(headers_sent)) {
    SG(sapi_headers).http_response_code = 500;
  }
  if (slot->bailed && slot->uncaught) {
    /* the bailout is how the exception ended the request, not a crash */
    CG(unclean_shutdown) = 0;
  }

  fa.others_in_flight = fa.active > 0;
  fa_end_request(slot);
  fa.others_in_flight = false;
  fa_unbind();

  if (!Z_ISUNDEF(*retval) && Z_TYPE_P(retval) != IS_NULL) {
    go_frankenphp_async_finish(thread, slot->index, retval);
  } else {
    go_frankenphp_async_finish(thread, slot->index, NULL);
  }
  zval_ptr_dtor(retval);
  ZVAL_UNDEF(retval);
  go_frankenphp_async_activate(thread, -1);
}

/* Forgets the scheduler of a worker script that ended: the next run of the
 * script starts from nothing. */
static void fa_reset(void) {
  fa_provider_uninstall();
  if (fa.slots) {
    for (int i = 0; i < fa.size; i++) {
      php_request_context_destroy(fa.slots[i].ctx);
    }
    free(fa.slots);
  }
  memset(&fa, 0, sizeof(fa));
}

/* Unwinds every suspended request, each one still gets a response */
void frankenphp_async_abort(void) {
  if (!fa.slots) {
    return;
  }

  for (int i = 0; i < fa.size; i++) {
    fa_slot *slot = &fa.slots[i];

    if (!slot->active) {
      continue;
    }

    slot->aborting = true;
    slot->io_waiting = slot->io_ready = false;
    fa_unpark(slot);
    go_frankenphp_async_activate(frankenphp_thread_index(), slot->index);
    fa_switch_to(slot);
    if (!SG(headers_sent)) {
      SG(sapi_headers).http_response_code = 500;
    }
    fa_finish(slot);
  }
  go_frankenphp_async_stop(frankenphp_thread_index());
  /* nothing of a request is left to end: what the engine shutdown has to run
   * and restore is put back in place */
  php_worker_request_abort();
  fa_reset();
}

static bool fa_start(fa_slot *slot, zval *params) {
  fa_leave_unbound();

  if (zend_fiber_init_context(&slot->context, fa_execute, fa_execute,
                              EG(fiber_stack_size)) == FAILURE) {
    /* no stack for another request: this one is told so, the rest go on */
    fa_unbind();
    zval_ptr_dtor(params);
    go_frankenphp_async_reject(frankenphp_thread_index(), slot->index, 503);
    return false;
  }

  slot->active = true;
  slot->executed = 0;
  slot->done = slot->bailed = slot->aborting = slot->blocked_logged = false;
  slot->uncaught = false;
  slot->io_waiting = slot->io_ready = false;
  fa.active++;
  ZVAL_COPY_VALUE(&slot->params, params);
  ZVAL_UNDEF(&slot->retval);
  slot->resume_context = &slot->context;
  return true;
}

static bool fa_init(zend_fcall_info_cache *fcc) {
  (void)fcc;
  if (fa.slots) {
    return true;
  }

  /* the waits of the requests go through this thread's provider */
  if (!fa_provider_install()) {
    return false;
  }

  int fd = go_frankenphp_async_start(frankenphp_thread_index());
  if (fd < 0) {
    fa_provider_uninstall();
    return false;
  }

  fa.size = frankenphp_async_concurrency;
  fa.slots = calloc(fa.size, sizeof(*fa.slots));
  fa.wake_fd = fd;
  fa.event_fd = go_frankenphp_async_event_fd(frankenphp_thread_index());
  fa.active = 0;
  fa.draining = fa.restart = false;
  fa.baseline = false;

  for (int i = 0; i < fa.size; i++) {
    fa.slots[i].index = i;
    ZVAL_UNDEF(&fa.slots[i].params);
    ZVAL_UNDEF(&fa.slots[i].retval);
    fa.slots[i].ctx = php_request_context_create();
  }

  /* the dummy request that ran the worker script's boot is over */
  frankenphp_release_super_globals();
  fa_unbind();
  return true;
}

/* The event loop. Returns true when a request was completed, false when the
 * script should end and nothing is in flight. */
bool frankenphp_async_handle_request(zend_fcall_info *fci,
                                     zend_fcall_info_cache *fcc) {
  struct pollfd *fds = NULL;
  size_t fds_size = 0;
  bool completed = false;

  (void)fci;

  if (fa.current) {
    zend_throw_error(NULL, "frankenphp_handle_request() cannot be called "
                           "while a request is being handled");
    return false;
  }

  if (!fa_init(fcc)) {
    if (!EG(exception)) {
      zend_throw_error(NULL, "async worker mode could not be started");
    }
    return false;
  }

  while (!completed) {
    bool draining = fa.draining || fa.restart;
    size_t nfds = 0, needed = (size_t)fa.size + 2;
    uint64_t now = fa_now();
    int timeout = -1;

    if (draining && !fa.active) {
      break;
    }

    for (int i = 0; i < fa.size; i++) {
      needed += fa.slots[i].active ? fa.slots[i].nfds : 0;
    }
    if (needed > fds_size) {
      fds_size = needed * 2;
      fds = safe_erealloc(fds, fds_size, sizeof(*fds), 0);
    }

    /* what the suspended requests wait for */
    for (int i = 0; i < fa.size; i++) {
      fa_slot *slot = &fa.slots[i];

      if (!slot->active) {
        continue;
      }
      if (slot->nfds) {
        memcpy(&fds[nfds], slot->fds, slot->nfds * sizeof(*fds));
        nfds += slot->nfds;
      }
      if (slot->deadline) {
        int left = slot->deadline > now ? (int)(slot->deadline - now) : 0;
        timeout = timeout < 0 ? left : MIN(timeout, left);
      }
    }

    /* and what new requests arrive on */
    bool listening = !draining && fa.active < fa.size;
    size_t wake_at = nfds;
    if (listening) {
      fds[nfds++] = (struct pollfd){.fd = fa.wake_fd, .events = POLLIN};
    }
    size_t event_at = nfds;
    fds[nfds++] = (struct pollfd){.fd = fa.event_fd, .events = POLLIN};

    if (poll(fds, nfds, timeout) < 0 && errno != EINTR) {
      fa.draining = true;
      continue;
    }
    now = fa_now();

    /* the thread is being killed: it is not going to get another chance */
    if (frankenphp_atomic_bool_load(&EG(timed_out))) {
      fa.draining = true;
      break;
    }

    /* the body and the response goroutines that have news */
    if (fds[event_at].revents & (POLLIN | POLLERR | POLLHUP)) {
      int ids[64];
      int got;

      do {
        got = go_frankenphp_async_events(frankenphp_thread_index(), ids, 64);
        for (int i = 0; i < got; i++) {
          if (ids[i] >= 0 && ids[i] < fa.size && fa.slots[ids[i]].io_waiting) {
            fa.slots[ids[i]].io_ready = true;
          }
        }
      } while (got == 64);
    }

    /* continue the requests that can run */
    size_t at = 0;
    for (int i = 0; i < fa.size && !completed; i++) {
      fa_slot *slot = &fa.slots[i];
      int ready = 0;

      if (!slot->active) {
        continue;
      }
      for (unsigned int n = 0; n < slot->nfds; n++) {
        slot->fds[n].revents = fds[at + n].revents;
        ready += fds[at + n].revents != 0;
      }
      at += slot->nfds;

      if (slot->io_waiting) {
        if (!slot->io_ready) {
          continue;
        }
        slot->io_waiting = slot->io_ready = false;
      } else if (!ready && (!slot->deadline || slot->deadline > now)) {
        continue;
      }

      slot->wait_result = ready;
      slot->nfds = 0;
      slot->deadline = 0;
      fa_unpark(slot);
      if (fa_run(slot)) {
        bool bailed = slot->bailed && !slot->uncaught;

        fa_finish(slot);
        completed = true;
        if (bailed) {
          /* The application may be left half way through something: do not
           * reuse it, but let the requests that are running finish. */
          fa.restart = true;
        }
      }
    }

    if (completed) {
      break;
    }

    /* take the new requests */
    if (listening && (fds[wake_at].revents & (POLLIN | POLLERR | POLLHUP))) {
      for (;;) {
        fa_slot *slot = NULL;

        for (int i = 0; i < fa.size && !slot; i++) {
          if (!fa.slots[i].active) {
            slot = &fa.slots[i];
          }
        }
        if (!slot) {
          break;
        }

        zval params;
        ZVAL_UNDEF(&params);
        int got = go_frankenphp_async_next(frankenphp_thread_index(),
                                           slot->index, &params);
        if (got == 0) {
          break;
        }
        if (got == 2) {
          fa.draining = true;
          break;
        }

        zend_fcc_dup(&slot->fcc, fcc);
        if (!fa_start(slot, &params)) {
          zend_fcc_dtor(&slot->fcc);
          continue;
        }
        if (fa_run(slot)) {
          bool bailed = slot->bailed && !slot->uncaught;

          fa_finish(slot);
          completed = true;
          if (bailed) {
            fa.restart = true;
          }
          break;
        }
      }
    }
  }

  if (fds) {
    efree(fds);
  }

  if (!completed) {
    /* nothing more to come: the script ends. What is still suspended (the
     * thread is being killed) is unwound by frankenphp_async_abort(). */
    go_frankenphp_async_stop(frankenphp_thread_index());
    if (!fa.active) {
      fa_reset();
    }
  }

  return completed;
}

bool frankenphp_async_supported(void) { return true; }

bool frankenphp_async_install(void) {
  /* process wide, once, before the PHP threads start. The IO provider is
   * registered by each worker thread when its scheduler starts (fa_init()),
   * as FG(io_hooks) is per thread. */
  php_request_context_set_idle(fa_unbind, fa_leave_unbound);
  return true;
}

#else /* !FRANKENPHP_ASYNC */

bool frankenphp_async_supported(void) { return false; }
bool frankenphp_async_install(void) { return false; }

#endif
