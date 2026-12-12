//go:build unix

package frankenphp

// #include "frankenphp.h"
import "C"
import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"syscall"
	"unsafe"

	"github.com/dunglas/frankenphp/internal/state"
)

// asyncThread is the Go side of an async worker thread (DESIGN-async.md): the
// thread serves up to `concurrency` requests at once, each in a fiber, and
// waits in poll() for the fibers' descriptors and for new work. This type owns
// the pipe the C scheduler polls and the goroutine that feeds it.
type asyncThread struct {
	handler     *workerThread
	thread      *phpThread
	concurrency int

	// one token per free slot, held by the feeder while it waits for a request
	tokens chan struct{}
	// closed when the script that runs the scheduler ends
	stopChan chan struct{}
	done     chan struct{}

	wakeR, wakeW int
	// the descriptor the scheduler polls for the IO of the requests it runs
	evR, evW int
	// slots whose body or response IO progressed, see pushEvent
	events   []int
	evQueued []bool
	closed   bool

	mu sync.Mutex
	// requests the feeder received that the scheduler did not take yet
	queue []*frankenPHPContext
	// the requests being served, by slot
	slots []*frankenPHPContext
	// nothing more is accepted: the thread shuts down or restarts
	draining bool
	// max_requests was reached: the thread is rebooted once it is idle
	reboot   bool
	stopOnce sync.Once
}

// ErrAsyncWorkerStopped is what a request sees when its worker thread ends
// before the scheduler took it.
var ErrAsyncWorkerStopped = ErrRejected{"worker stopped", 503}

var errAsyncUnsupported = errors.New("concurrency > 1 needs a PHP build with the IO wait hooks (php-src branch fpm-worker-async)")

func newAsyncThread(handler *workerThread) (*asyncThread, error) {
	var p, e [2]int
	for _, pipe := range []*[2]int{&p, &e} {
		if err := syscall.Pipe(pipe[:]); err != nil {
			return nil, err
		}

		for _, fd := range pipe {
			syscall.CloseOnExec(fd)
			if err := syscall.SetNonblock(fd, true); err != nil {
				_ = syscall.Close(pipe[0])
				_ = syscall.Close(pipe[1])

				return nil, err
			}
		}
	}

	n := handler.worker.concurrency
	a := &asyncThread{
		handler:     handler,
		thread:      handler.thread,
		concurrency: n,
		tokens:      make(chan struct{}, n),
		stopChan:    make(chan struct{}),
		done:        make(chan struct{}),
		wakeR:       p[0],
		wakeW:       p[1],
		evR:         e[0],
		evW:         e[1],
		evQueued:    make([]bool, n),
		slots:       make([]*frankenPHPContext, n),
	}
	for range n {
		a.tokens <- struct{}{}
	}

	return a, nil
}

// wake makes the scheduler's poll() return. Must be called with a.mu held, see pop().
func (a *asyncThread) wake() {
	// a full pipe is already readable
	_, _ = syscall.Write(a.wakeW, []byte{1})
}

// pushEvent tells the scheduler that the IO a request waits for moved on. Safe
// to call from any goroutine, also after the thread stopped.
func (a *asyncThread) pushEvent(slot int) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed || a.evQueued[slot] {
		return
	}
	a.evQueued[slot] = true
	a.events = append(a.events, slot)
	_, _ = syscall.Write(a.evW, []byte{1})
}

// takeEvents moves the pending events out, for the scheduler.
func (a *asyncThread) takeEvents(out []int) int {
	a.mu.Lock()
	defer a.mu.Unlock()

	n := copy(out, a.events)
	for _, slot := range a.events[:n] {
		a.evQueued[slot] = false
	}
	a.events = a.events[:copy(a.events, a.events[n:])]

	// a left over event keeps the descriptor readable
	if len(a.events) == 0 {
		var buf [64]byte
		for {
			if m, err := syscall.Read(a.evR, buf[:]); m <= 0 || err != nil {
				break
			}
		}
	}

	return n
}

// feed hands the requests the worker dispatches to this thread to the
// scheduler, one free slot at a time. It waits on what a plain worker thread
// waits on, so worker.handleRequest sends to it the way it sends to a thread
// that is idle.
func (a *asyncThread) feed(drain <-chan struct{}) {
	defer close(a.done)

	handled := 0

	for {
		select {
		case <-a.tokens:
		case <-a.stopChan:
			return
		case <-drain:
			a.setDraining(false)

			return
		}

		var fc *frankenPHPContext
		select {
		case <-drain:
			a.tokens <- struct{}{}
			a.setDraining(false)

			return
		case <-a.stopChan:
			return
		case fc = <-a.thread.requestChan:
		case fc = <-a.handler.worker.requestChan:
		}

		handled++
		reboot := maxRequestsPerThread > 0 && handled >= maxRequestsPerThread

		a.mu.Lock()
		a.queue = append(a.queue, fc)
		if reboot {
			a.draining = true
			a.reboot = true
		}
		a.wake()
		a.mu.Unlock()

		if reboot {
			return
		}
	}
}

func (a *asyncThread) setDraining(reboot bool) {
	a.mu.Lock()
	a.draining = true
	a.reboot = a.reboot || reboot
	a.wake()
	a.mu.Unlock()
}

// pop returns the next queued request. 0: none, 1: got one, 2: the thread is
// draining and the queue is empty.
func (a *asyncThread) pop() (*frankenPHPContext, int) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if len(a.queue) > 0 {
		fc := a.queue[0]
		a.queue[0] = nil
		a.queue = a.queue[1:]

		return fc, 1
	}

	// the queue is empty and nothing can be pushed meanwhile (the feeder pushes
	// and writes under the lock), so the bytes that are left belong to requests
	// already taken
	var buf [64]byte
	for {
		if n, err := syscall.Read(a.wakeR, buf[:]); n <= 0 || err != nil {
			break
		}
	}

	if a.draining {
		return nil, 2
	}

	return nil, 0
}

// stop ends the feeder, drops what was queued and closes the pipe. The slots
// still in flight (a thread that is killed) are closed by closeInFlight.
func (a *asyncThread) stop() {
	a.stopOnce.Do(func() {
		close(a.stopChan)
		<-a.done

		a.mu.Lock()
		queued := a.queue
		a.queue = nil
		reboot := a.reboot
		a.mu.Unlock()

		// a request the scheduler never took must not wait for ever. When the
		// script restarts (it ended after a fatal error) another thread, or this
		// one once it is back, serves it; on shutdown it is refused.
		for _, fc := range queued {
			select {
			case <-a.thread.drainChan:
				fc.reject(ErrAsyncWorkerStopped)
			default:
				go a.redispatch(fc)
			}
		}

		_ = syscall.Close(a.wakeR)
		_ = syscall.Close(a.wakeW)

		a.mu.Lock()
		a.closed = true
		_ = syscall.Close(a.evR)
		_ = syscall.Close(a.evW)
		a.mu.Unlock()

		if reboot {
			a.thread.reboot()
		}
	})
}

func (a *asyncThread) redispatch(fc *frankenPHPContext) {
	select {
	case a.handler.worker.requestChan <- fc:
	case <-fc.ctx.Done():
		fc.reject(ErrAsyncWorkerStopped)
	case <-globalCtx.Done():
		fc.reject(ErrAsyncWorkerStopped)
	}
}

// closeInFlight ends the requests that were never reported as finished, after
// a crash of the worker script.
func (a *asyncThread) closeInFlight() {
	for i, fc := range a.slots {
		if fc != nil {
			a.slots[i] = nil
			fc.closeContext()
			fc.pinner.Unpin()
		}
	}
}

// activate makes the request in a slot the one the SAPI callbacks of this
// thread talk about, -1 for none.
func (a *asyncThread) activate(slot int) {
	var fc *frankenPHPContext
	if slot >= 0 {
		fc = a.slots[slot]
	}

	a.thread.contextMu.Lock()
	a.handler.workerFrankenPHPContext = fc
	a.thread.contextMu.Unlock()
	a.thread.asyncCurrent = fc
}

func (a *asyncThread) takeToken() {
	select {
	case a.tokens <- struct{}{}:
	default:
	}
}

// validateAsyncWorkers rejects the workers a PHP without the hooks cannot run
// and installs the wait handler, before any PHP thread exists.
func startAsyncSupport(opts []workerOpt) error {
	needed := false
	for _, o := range opts {
		if o.concurrency > 1 {
			needed = true
		}
	}
	if !needed {
		return nil
	}

	if !bool(C.frankenphp_async_supported()) || !bool(C.frankenphp_async_install()) {
		return errAsyncUnsupported
	}

	return nil
}

// go_frankenphp_async_start is called once by each run of an async worker
// script, from its first frankenphp_handle_request(). It returns the
// descriptor to poll for new work, or -1.
//
//export go_frankenphp_async_start
func go_frankenphp_async_start(threadIndex C.uintptr_t) C.int {
	thread := phpThreads[threadIndex]
	handler := thread.handler.(*workerThread)

	thread.Unpin()

	// Clear the first dummy request created to initialize the worker
	if handler.isBootingScript {
		handler.isBootingScript = false
		handler.failureCount = 0
		if !C.frankenphp_shutdown_dummy_request() {
			panic("Not in CGI context")
		}

		// worker is truly ready only after reaching frankenphp_handle_request()
		metrics.ReadyWorker(handler.worker.name)
	}

	if handler.state.Is(state.TransitionComplete) {
		handler.state.Set(state.Ready)
	}

	a, err := newAsyncThread(handler)
	if err != nil {
		globalLogger.LogAttrs(globalCtx, slog.LevelError, "async worker: cannot start", slog.Any("error", err), slog.Int("thread", thread.threadIndex))

		return -1
	}

	handler.async = a
	go a.feed(thread.drainChan)

	return C.int(a.wakeR)
}

// go_frankenphp_async_next takes the next request into a slot: 1 got one
// (the scheduler activates it), 0 none queued, 2 draining.
//
//export go_frankenphp_async_next
func go_frankenphp_async_next(threadIndex C.uintptr_t, slot C.int, parameters *C.zval) C.int {
	handler := phpThreads[threadIndex].handler.(*workerThread)
	a := handler.async

	fc, got := a.pop()
	if got != 1 {
		return C.int(got)
	}

	handler.requestCount++
	a.slots[slot] = fc
	fc.aio = newAsyncIO(a, int(slot), fc)

	if fc.logger.Enabled(fc.ctx, slog.LevelDebug) {
		attrs := []slog.Attr{slog.String("worker", handler.worker.name), slog.Int("thread", handler.thread.threadIndex), slog.Int("slot", int(slot))}
		if fc.request != nil {
			attrs = append(attrs, slog.String("url", fc.request.RequestURI))
		}
		fc.logger.LogAttrs(fc.ctx, slog.LevelDebug, "request handling started", attrs...)
	}

	// the scheduler makes it the current request when it switches to it: while
	// the thread is between requests its SAPI state must not see this request,
	// leaving that state would read the body

	if p := fc.handlerParameters; p != nil {
		// built on the worker thread and released by the scheduler
		phpValueInto(p, parameters)
	}

	return 1
}

// go_frankenphp_async_activate sets the request the SAPI callbacks talk about.
//
//export go_frankenphp_async_activate
func go_frankenphp_async_activate(threadIndex C.uintptr_t, slot C.int) {
	if a := phpThreads[threadIndex].handler.(*workerThread).async; a != nil {
		a.activate(int(slot))
	}
}

// go_frankenphp_async_finish ends the request of a slot.
//
//export go_frankenphp_async_finish
func go_frankenphp_async_finish(threadIndex C.uintptr_t, slot C.int, retval *C.zval) {
	thread := phpThreads[threadIndex]
	handler := thread.handler.(*workerThread)
	a := handler.async
	fc := a.slots[slot]

	if retval != nil {
		r, err := GoValue[any](unsafe.Pointer(retval))
		if err != nil && fc.logger.Enabled(fc.ctx, slog.LevelError) {
			fc.logger.LogAttrs(fc.ctx, slog.LevelError, "cannot convert return value", slog.Any("error", err), slog.Int("thread", thread.threadIndex))
		}

		fc.handlerReturn = r
	}

	thread.requestCount.Add(1)
	a.slots[slot] = nil
	fc.closeContext()
	fc.pinner.Unpin()
	a.takeToken()

	if fc.logger.Enabled(fc.ctx, slog.LevelDebug) {
		attrs := []slog.Attr{slog.String("worker", handler.worker.name), slog.Int("thread", thread.threadIndex), slog.Int("slot", int(slot))}
		if fc.request != nil {
			attrs = append(attrs, slog.String("url", fc.request.RequestURI))
		}
		fc.logger.LogAttrs(fc.ctx, slog.LevelDebug, "request handling finished", attrs...)
	}
}

// go_frankenphp_async_reject answers a request that could not be started.
//
//export go_frankenphp_async_reject
func go_frankenphp_async_reject(threadIndex C.uintptr_t, slot C.int, status C.int) {
	handler := phpThreads[threadIndex].handler.(*workerThread)
	a := handler.async
	fc := a.slots[slot]

	a.slots[slot] = nil
	if fc.responseWriter != nil && !fc.headersWritten {
		fc.responseWriter.WriteHeader(int(status))
		fc.headersWritten = true
	}
	fc.closeContext()
	fc.pinner.Unpin()
	a.takeToken()
}

// go_frankenphp_async_stop is called when the scheduler ends: no new request.
//
//export go_frankenphp_async_stop
func go_frankenphp_async_stop(threadIndex C.uintptr_t) {
	if a := phpThreads[threadIndex].handler.(*workerThread).async; a != nil {
		a.stop()
	}
}

func asyncConcurrencyError(w workerOpt) error {
	return fmt.Errorf("worker %q: concurrency must be between 0 and %d, got %d", w.fileName, maxWorkerConcurrency, w.concurrency)
}

const maxWorkerConcurrency = 4096

// go_frankenphp_async_event_fd returns the descriptor that becomes readable
// when a request's body or response IO moved on.
//
//export go_frankenphp_async_event_fd
func go_frankenphp_async_event_fd(threadIndex C.uintptr_t) C.int {
	return C.int(phpThreads[threadIndex].handler.(*workerThread).async.evR)
}

// go_frankenphp_async_events returns the slots that have news.
//
//export go_frankenphp_async_events
func go_frankenphp_async_events(threadIndex C.uintptr_t, slots *C.int, max C.int) C.int {
	a := phpThreads[threadIndex].handler.(*workerThread).async
	out := make([]int, int(max))
	n := a.takeEvents(out)
	dst := unsafe.Slice((*C.int)(unsafe.Pointer(slots)), int(max))
	for i := range n {
		dst[i] = C.int(out[i])
	}

	return C.int(n)
}

// go_frankenphp_async_read_post reads the request body. It returns 0 when it
// has the bytes, 1 when the read is still going (wait, then call again), and 2
// when the request is not served by an async worker thread.
//
//export go_frankenphp_async_read_post
func go_frankenphp_async_read_post(threadIndex C.uintptr_t, cBuf *C.char, countBytes C.size_t, readBytes *C.size_t, tooLarge *C.bool, block C.bool) C.int {
	fc := phpThreads[threadIndex].handler.frankenPHPContext()
	if fc == nil || fc.aio == nil {
		return 2
	}

	n, big, pending := fc.aio.readBody(unsafe.Slice((*byte)(unsafe.Pointer(cBuf)), countBytes), bool(block))
	if pending {
		return 1
	}

	*readBytes = C.size_t(n)
	*tooLarge = C.bool(big)
	if big && !fc.headersWritten {
		fc.reject(ErrRequestBodyTooLarge)
	}

	return 0
}

// go_frankenphp_async_write_blocked reports whether the request has queued more
// response than its client takes: it should wait.
//
//export go_frankenphp_async_write_blocked
func go_frankenphp_async_write_blocked(threadIndex C.uintptr_t) C.bool {
	fc := phpThreads[threadIndex].handler.frankenPHPContext()

	return fc != nil && fc.aio != nil && C.bool(fc.aio.blocked())
}
