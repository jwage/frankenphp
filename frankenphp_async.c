/* Async worker mode: one worker thread serves several requests at once, each
 * in its own fiber, and runs another while one waits for IO that goes through
 * the php_io_wait_handler hook.
 *
 * A port of the scheduler in sapi/fpm/fpm/fpm_worker.c (fpm_async_*) of the
 * php-src branch fpm-worker-async, with the FastCGI accept replaced by a wake
 * pipe owned by the Go side. See DESIGN-async.md. */

#include "frankenphp.h"
#include "frankenphp_async.h"

#ifdef FRANKENPHP_ASYNC

#include <SAPI.h>
#include <Zend/zend_exceptions.h>
#include <Zend/zend_fibers.h>
#include <Zend/zend_ini.h>
#include <errno.h>
#include <ext/standard/basic_functions.h>
#include <php.h>
#include <php_main.h>
#include <php_network.h>
#include <php_offload.h>
#include <php_output.h>
#include <php_variables.h>
#include <poll.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef HAVE_PHP_SESSION
#include <ext/session/php_session.h>
#endif

#include "_cgo_export.h"

#define FA_THREAD_LOCAL __thread

static const char *const fa_superglobals[] = {"_GET",   "_POST",  "_COOKIE",
                                              "_SERVER", "_FILES", "_REQUEST",
                                              "_SESSION"};
#define FA_SUPERGLOBALS (sizeof(fa_superglobals) / sizeof(fa_superglobals[0]))

/* the error and exception handlers of a request */
typedef struct {
  zval error_handler;
  zval exception_handler;
  int error_handler_reporting;
  zend_stack error_reporting_stack;
  zend_stack error_handlers;
  zend_stack exception_handlers;
} fa_handlers;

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

  /* request state while suspended */
  sapi_globals_struct sapi;
  zend_output_globals output;
  zval superglobals[FA_SUPERGLOBALS];
  char *module_state;
  fa_handlers handlers;
  HashTable ini_current;
  bool has_ini_current;
  zval http_globals[NUM_TRACK_VARS];
  HashTable *shutdown_functions;
  bool shutdown_swapped;
  zend_ini_snapshot *ini_before;
  int connection_status;
  int header_is_being_sent;
  int exit_status;
  HashTable *prepared_env;
  HashTable *sandboxed_env;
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
   * php_request_reset() */
  bool baseline;
  bool others_in_flight;
  bool shutdown_functions_swapped;
  HashTable *boot_shutdown_functions;
  zend_ini_snapshot *ini_before;
  fa_handlers boot_handlers;
  bool has_boot_handlers;
} fa;

static zend_function fa_frame = {ZEND_INTERNAL_FUNCTION};

/* ------------------------------------------------------------------ */
/* engine globals as plain structs, for ZTS and NTS alike              */

static sapi_globals_struct *fa_sapi_globals(void) {
  return (sapi_globals_struct *)((char *)&SG(server_context) -
                                 offsetof(sapi_globals_struct, server_context));
}

static zend_output_globals *fa_output_globals(void) {
  return (zend_output_globals *)((char *)&OG(handlers) -
                                 offsetof(zend_output_globals, handlers));
}

static uint64_t fa_now(void) {
  struct timespec now;

  clock_gettime(CLOCK_MONOTONIC, &now);
  return (uint64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

/* ------------------------------------------------------------------ */
/* the ini values a request changed                                    */

static void fa_ini_value_dtor(zval *value) {
  if (Z_TYPE_P(value) == IS_STRING) {
    zend_string_release(Z_STR_P(value));
  }
}

static void fa_snapshot_ini(void) { fa.ini_before = zend_ini_snapshot_create(); }

static void fa_forget_ini(void) {
  if (fa.ini_before) {
    zend_ini_snapshot_free(fa.ini_before);
    fa.ini_before = NULL;
  }
}

static void fa_restore_ini_values(void) {
  if (fa.ini_before) {
    zend_ini_snapshot_restore(fa.ini_before);
  }
}

static void fa_restore_ini(void) {
  fa_restore_ini_values();
  fa_forget_ini();
}

/* ------------------------------------------------------------------ */
/* the state between requests                                          */

/* Enters the state between two requests: output and the SAPI are active but
 * belong to nobody, so that code the scheduler runs has somewhere to write. */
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
  /* what a request that is set aside owns is in its slot: sapi_deactivate() of
   * the next one would free it, and the request again when it is back */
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

/* Leaves it, dropping whatever was produced while unbound. */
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
/* exceptions and memory                                               */

/* Deals with what a part of the request left in EG(exception): exit() ends
 * just that part, anything else is returned to the caller. */
static zend_object *fa_take_exception(void) {
  if (!EG(exception)) {
    return NULL;
  }

  if (!zend_is_unwind_exit(EG(exception)) &&
      !zend_is_graceful_exit(EG(exception)) &&
      Z_TYPE(EG(user_exception_handler)) != IS_UNDEF) {
    zend_user_exception_handler();
    if (!EG(exception)) {
      return NULL;
    }
  }

  zend_object *exception = EG(exception);

  if (zend_is_unwind_exit(exception) || zend_is_graceful_exit(exception)) {
    zend_clear_exception();
    return NULL;
  }

  GC_ADDREF(exception);
  zend_clear_exception();
  return exception;
}

/* For shutdown functions, output handlers and destructors: the response is
 * over, so what they throw is only reported. */
static void fa_report_late_exception(void) {
  zend_object *exception = fa_take_exception();

  if (exception) {
    zend_exception_error(exception, E_WARNING);
  }
}

static bool fa_ran_out_of_memory(void) {
  zend_handle_delayed_oom();

  return EG(delayed_oom).state != ZEND_OOM_STATE_NONE;
}

/* ------------------------------------------------------------------ */
/* error and exception handlers: what the script installed while booting
 * stays, what a request installed does not outlive it                 */

static void fa_copy_stack(zend_stack *to, const zend_stack *from, int size,
                          bool zvals) {
  char *elements = zend_stack_base(from);

  zend_stack_init(to, size);
  for (int i = 0; i < zend_stack_count(from); i++) {
    if (zvals) {
      zval copy;

      ZVAL_COPY(&copy, (zval *)(elements + i * size));
      zend_stack_push(to, &copy);
    } else {
      zend_stack_push(to, elements + i * size);
    }
  }
}

static void fa_copy_handlers(fa_handlers *to, const fa_handlers *from) {
  ZVAL_COPY(&to->error_handler, &from->error_handler);
  ZVAL_COPY(&to->exception_handler, &from->exception_handler);
  to->error_handler_reporting = from->error_handler_reporting;
  fa_copy_stack(&to->error_reporting_stack, &from->error_reporting_stack,
                sizeof(int), false);
  fa_copy_stack(&to->error_handlers, &from->error_handlers, sizeof(zval), true);
  fa_copy_stack(&to->exception_handlers, &from->exception_handlers,
                sizeof(zval), true);
}

static void fa_destroy_handlers(fa_handlers *h) {
  zval_ptr_dtor(&h->error_handler);
  zval_ptr_dtor(&h->exception_handler);
  zend_stack_clean(&h->error_reporting_stack, NULL, 1);
  zend_stack_clean(&h->error_handlers, (void (*)(void *))ZVAL_PTR_DTOR, 1);
  zend_stack_clean(&h->exception_handlers, (void (*)(void *))ZVAL_PTR_DTOR, 1);
  zend_stack_destroy(&h->error_reporting_stack);
  zend_stack_destroy(&h->error_handlers);
  zend_stack_destroy(&h->exception_handlers);
}

/* The handlers of the running request, the engine's own copy moved out */
static void fa_take_handlers(fa_handlers *h) {
  h->error_handler = EG(user_error_handler);
  h->exception_handler = EG(user_exception_handler);
  h->error_handler_reporting = EG(user_error_handler_error_reporting);
  h->error_reporting_stack = EG(user_error_handlers_error_reporting);
  h->error_handlers = EG(user_error_handlers);
  h->exception_handlers = EG(user_exception_handlers);
}

static void fa_put_handlers(const fa_handlers *h) {
  EG(user_error_handler) = h->error_handler;
  EG(user_exception_handler) = h->exception_handler;
  EG(user_error_handler_error_reporting) = h->error_handler_reporting;
  EG(user_error_handlers_error_reporting) = h->error_reporting_stack;
  EG(user_error_handlers) = h->error_handlers;
  EG(user_exception_handlers) = h->exception_handlers;
}

static void fa_capture_handlers(void) {
  fa_handlers current;

  if (fa.has_boot_handlers) {
    fa_destroy_handlers(&fa.boot_handlers);
  }
  fa_take_handlers(&current);
  fa_copy_handlers(&fa.boot_handlers, &current);
  fa.has_boot_handlers = true;
}

static void fa_install_boot_handlers(void) {
  fa_handlers fresh;

  fa_copy_handlers(&fresh, &fa.boot_handlers);
  fa_put_handlers(&fresh);
}

static void fa_restore_handlers(void) {
  fa_handlers current;

  if (!fa.has_boot_handlers) {
    return;
  }

  fa_take_handlers(&current);
  fa_destroy_handlers(&current);
  fa_install_boot_handlers();
  fa_destroy_handlers(&fa.boot_handlers);
  fa.has_boot_handlers = false;
}

/* ------------------------------------------------------------------ */
/* shutdown functions: those of the worker script boot are set aside during
 * a request, a request runs its own when it ends                      */

static void fa_swap_shutdown_functions(void) {
  fa.boot_shutdown_functions = BG(user_shutdown_function_names);
  BG(user_shutdown_function_names) = NULL;
  fa.shutdown_functions_swapped = true;
}

static void fa_run_shutdown_functions(void) {
  php_call_shutdown_functions();
  php_free_shutdown_functions();

  BG(user_shutdown_function_names) = fa.boot_shutdown_functions;
  fa.shutdown_functions_swapped = false;
}

/* ------------------------------------------------------------------ */
/* superglobals                                                        */

/* The request data is dropped, so that destructors of objects held by it run
 * now, while the request's output is still active. */
static void fa_release_superglobals(void) { frankenphp_release_super_globals(); }

/* ------------------------------------------------------------------ */
/* the request's end                                                   */

static void fa_end_request(fa_slot *slot) {
  if (fa.shutdown_functions_swapped) {
    fa_run_shutdown_functions();
    fa_report_late_exception();
  }

  zend_try {
    php_output_end_all();
    fa_report_late_exception();
  }
  zend_end_try();

  /* what each module undoes at the end of a request */
  php_request_reset_others_in_flight = fa.others_in_flight;
  php_request_reset(false);
  php_request_reset_others_in_flight = false;
  fa_restore_handlers();
  fa.baseline = false;
  if (fa.others_in_flight) {
    /* the requests set aside have their own state, the next one starts from
     * here */
    php_request_reset_others_in_flight = true;
    php_request_reset(true);
    php_request_reset_others_in_flight = false;
    fa_capture_handlers();
    fa.baseline = true;
  }
  fa_report_late_exception();

  zend_try {
    fa_release_superglobals();
    fa_report_late_exception();
  }
  zend_end_try();

  /* a shutdown function or destructor may have run out of memory */
  if (fa_ran_out_of_memory()) {
    fa.restart = true;
    EG(delayed_oom).state = ZEND_OOM_STATE_NONE;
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
  fa_restore_ini();
  zend_set_memory_limit(PG(memory_limit));

  if (PG(last_error_message)) {
    zend_string_release(PG(last_error_message));
    PG(last_error_message) = NULL;
  }
  if (PG(last_error_file)) {
    zend_string_release(PG(last_error_file));
    PG(last_error_file) = NULL;
  }
  PG(last_error_type) = 0;
  PG(last_error_lineno) = 0;
  (void)slot;
}

/* ------------------------------------------------------------------ */
/* suspending and resuming                                             */

/* php_io_wait_handler: suspends the running request instead of blocking */
static int fa_wait(struct pollfd *fds, unsigned int nfds, int timeout_ms) {
  fa_slot *slot = fa.current;
  zend_fiber_transfer transfer = {0};

  if (!slot || slot->aborting || zend_fiber_switch_blocked()) {
    /* every other thread, and the one place where a request that could give
     * way does not: a fiber switch is not allowed in a destructor or the
     * garbage collector */
    return poll(fds, nfds, timeout_ms);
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

  if (slot->aborting) {
    zend_bailout();
  }

  return slot->wait_result;
}

/* Whether the running request can give way to another one */
static bool fa_can_yield(void) {
  fa_slot *slot = fa.current;

  return slot && !slot->aborting && !zend_fiber_switch_blocked() &&
         EG(current_fiber_context) != slot->caller;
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
    fa_snapshot_ini();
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

    frankenphp_reset_super_globals();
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
      php_request_reset(true);
      started = true;
    }
    zend_end_try();

    if (!started) {
      zend_unset_timeout();
      SG(sapi_headers).http_response_code = 500;
      fa.restart = true;
      return false;
    }
    fa_capture_handlers();
    fa.baseline = true;
  }

  /* A client going away must not unwind the worker script. */
  PG(ignore_user_abort) = 1;
  fa_swap_shutdown_functions();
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

      if (fa_ran_out_of_memory()) {
        zend_bailout();
      }

      zend_object *exception = fa_take_exception();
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

/* The directives the request changed, with the values it gave them. They are
 * put back to what the script configured, which is what other requests start
 * from. */
static void fa_park_ini(fa_slot *slot) {
  zend_string *name;
  zend_ini_entry *entry;

  zend_hash_init(&slot->ini_current, 0, NULL, fa_ini_value_dtor, 0);
  slot->has_ini_current = true;

  if (EG(modified_ini_directives)) {
    ZEND_HASH_MAP_FOREACH_STR_KEY_PTR(EG(modified_ini_directives), name,
                                      entry) {
      zval value;

      if (!entry->value ||
          (fa.ini_before &&
           zend_ini_snapshot_is_unchanged(fa.ini_before, name, entry))) {
        continue;
      }
      ZVAL_STR_COPY(&value, entry->value);
      zend_hash_add_new(&slot->ini_current, name, &value);
    }
    ZEND_HASH_FOREACH_END();
  }

  fa_restore_ini_values();
}

static void fa_unpark_ini(fa_slot *slot) {
  zend_string *name;
  zval *value;

  if (!slot->has_ini_current) {
    return;
  }

  php_request_ini_restoring = true;
  ZEND_HASH_MAP_FOREACH_STR_KEY_VAL(&slot->ini_current, name, value) {
    zend_try {
      zend_alter_ini_entry_ex(name, Z_STR_P(value), PHP_INI_SYSTEM,
                              PHP_INI_STAGE_RUNTIME, /* force_change */ true);
    }
    zend_end_try();
  }
  ZEND_HASH_FOREACH_END();
  php_request_ini_restoring = false;

  zend_hash_destroy(&slot->ini_current);
  slot->has_ini_current = false;
}

/* Moves the state of the running request into its slot */
static void fa_park(fa_slot *slot) {
  slot->sapi = *fa_sapi_globals();
  slot->output = *fa_output_globals();
  php_request_state_save(slot->module_state);

  for (size_t i = 0; i < FA_SUPERGLOBALS; i++) {
    zval *value = zend_hash_str_find(&EG(symbol_table), fa_superglobals[i],
                                     strlen(fa_superglobals[i]));

    ZVAL_UNDEF(&slot->superglobals[i]);
    if (value) {
      ZVAL_COPY(&slot->superglobals[i], value);
      zend_hash_str_del(&EG(symbol_table), fa_superglobals[i],
                        strlen(fa_superglobals[i]));
    }
  }
  for (int i = 0; i < NUM_TRACK_VARS; i++) {
    /* $_ENV is shared */
    if (i != TRACK_VARS_ENV) {
      ZVAL_COPY_VALUE(&slot->http_globals[i], &PG(http_globals)[i]);
      ZVAL_UNDEF(&PG(http_globals)[i]);
    }
  }

  fa_take_handlers(&slot->handlers);
  fa_install_boot_handlers();
  fa_park_ini(slot);

  slot->shutdown_swapped = fa.shutdown_functions_swapped;
  if (slot->shutdown_swapped) {
    slot->shutdown_functions = BG(user_shutdown_function_names);
    BG(user_shutdown_function_names) = fa.boot_shutdown_functions;
    fa.shutdown_functions_swapped = false;
  }

  slot->ini_before = fa.ini_before;
  fa.ini_before = NULL;

  slot->connection_status = PG(connection_status);
  slot->header_is_being_sent = PG(header_is_being_sent);
  slot->exit_status = EG(exit_status);
  frankenphp_env_save(&slot->prepared_env, &slot->sandboxed_env);

  fa_unbind();
}

static void fa_unpark(fa_slot *slot) {
  fa_leave_unbound();

  *fa_sapi_globals() = slot->sapi;
  *fa_output_globals() = slot->output;
  /* the reverse of fa_park(): the ini values go back while the modules are
   * still in the state of a request that has done nothing (a session ini
   * setting cannot change once a session is active) */
  fa_unpark_ini(slot);
  php_request_state_restore(slot->module_state);

  for (size_t i = 0; i < FA_SUPERGLOBALS; i++) {
    if (!Z_ISUNDEF(slot->superglobals[i])) {
      zend_hash_str_update(&EG(symbol_table), fa_superglobals[i],
                           strlen(fa_superglobals[i]), &slot->superglobals[i]);
    }
  }
  for (int i = 0; i < NUM_TRACK_VARS; i++) {
    if (i != TRACK_VARS_ENV) {
      zval_ptr_dtor_nogc(&PG(http_globals)[i]);
      ZVAL_COPY_VALUE(&PG(http_globals)[i], &slot->http_globals[i]);
    }
  }

  {
    fa_handlers boot;

    fa_take_handlers(&boot);
    fa_destroy_handlers(&boot);
    fa_put_handlers(&slot->handlers);
  }

  if (slot->shutdown_swapped) {
    fa.boot_shutdown_functions = BG(user_shutdown_function_names);
    BG(user_shutdown_function_names) = slot->shutdown_functions;
    fa.shutdown_functions_swapped = true;
  }

  fa.ini_before = slot->ini_before;

  PG(connection_status) = slot->connection_status;
  PG(header_is_being_sent) = slot->header_is_being_sent;
  EG(exit_status) = slot->exit_status;
  frankenphp_env_restore(slot->prepared_env, slot->sandboxed_env);
}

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
  if (fa.slots) {
    for (int i = 0; i < fa.size; i++) {
      free(fa.slots[i].module_state);
    }
    free(fa.slots);
  }
  if (fa.has_boot_handlers) {
    fa_destroy_handlers(&fa.boot_handlers);
  }
  fa_forget_ini();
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

  int fd = go_frankenphp_async_start(frankenphp_thread_index());
  if (fd < 0) {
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
    fa.slots[i].module_state = malloc(php_request_state_size() + 1);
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
    zend_throw_error(NULL, "async worker mode could not be started");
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
  php_io_wait_handler = fa_wait;
  return true;
}

#else /* !FRANKENPHP_ASYNC */

bool frankenphp_async_supported(void) { return false; }
bool frankenphp_async_install(void) { return false; }

#endif
