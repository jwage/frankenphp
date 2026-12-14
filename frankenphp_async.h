#ifndef _FRANKENPHP_ASYNC_H
#define _FRANKENPHP_ASYNC_H

/* Async worker mode (DESIGN-async.md) needs the IO provider API and the
 * request context API of the php-src branch "fpm-async" (php_io_hooks.h,
 * php_io_hooks_ext.h, php_worker.h, php_request_context.h). Everything is compiled out of a PHP without them, or
 * when FRANKENPHP_NO_ASYNC is defined. */
#if !defined(PHP_WIN32) && !defined(FRANKENPHP_NO_ASYNC) && \
    defined(__has_include)
#if __has_include(<php_worker.h>) && __has_include(<php_request_context.h>) && \
    __has_include(<php_io_hooks_ext.h>)
#define FRANKENPHP_ASYNC 1
#endif
#endif

#include <php.h>
#include <php_streams.h>
#include <stdbool.h>

#define FRANKENPHP_THREAD_LOCAL __thread

/* how many requests the worker thread serves at once (0/1: a plain worker) */
extern FRANKENPHP_THREAD_LOCAL int frankenphp_async_concurrency;

#ifdef FRANKENPHP_ASYNC
/* run by frankenphp_handle_request(): the scheduler of the thread. Returns
 * true after a request completed, false when the thread has to stop. */
bool frankenphp_async_handle_request(zend_fcall_info *fci,
                                     zend_fcall_info_cache *fcc);
/* unwinds the requests still suspended when the worker script ended */
void frankenphp_async_abort(void);

/* helpers of frankenphp.c used by the scheduler */
void frankenphp_update_request_context(void);
void frankenphp_free_request_context(void);
void frankenphp_release_super_globals(void);
void frankenphp_reset_super_globals(void);
void frankenphp_release_request_body(php_stream *request_body);
void frankenphp_env_release(void);

/* the request body and the response go through Go goroutines: a request that
 * would block on them waits like it waits for any other IO. The first returns
 * false for a request that is not served by an async worker thread. */
bool frankenphp_async_read_post(char *buffer, size_t count, size_t *read,
                                bool *too_large);
void frankenphp_async_after_write(void);
#endif

#endif
