//go:build unix

package frankenphp

import (
	"errors"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// asyncWriteHighWater is how much response a request may have queued for its
// writer before PHP waits for the client to take some.
const asyncWriteHighWater = 256 << 10

// asyncIO carries the request body and the response of one request of an async
// worker thread, so that a slow client stalls the request and not the thread:
// the body is read, and the response written, by goroutines, and PHP waits for
// them the way it waits for any other IO (DESIGN-async.md, "Request body and
// response").
type asyncIO struct {
	a    *asyncThread
	slot int
	fc   *frankenPHPContext

	// the body: at most one read in flight
	bodyMu  sync.Mutex
	job     *asyncBodyJob
	bodyEnd bool

	// the response
	wmu     sync.Mutex
	wcond   *sync.Cond
	wq      []asyncWriteOp
	wbytes  int
	writing bool
	waiter  bool
	closing bool
	// the client is gone or a write failed
	broken atomic.Bool
}

type asyncBodyJob struct {
	buf      []byte
	n        int
	tooLarge bool
	done     chan struct{}
}

type asyncWriteOp struct {
	kind byte // 'd' data, 'f' flush, 'c' close
	data []byte
}

func newAsyncIO(a *asyncThread, slot int, fc *frankenPHPContext) *asyncIO {
	if fc.responseWriter == nil || fc.request == nil {
		return nil
	}

	io := &asyncIO{a: a, slot: slot, fc: fc}
	io.wcond = sync.NewCond(&io.wmu)

	return io
}

// notify tells the scheduler that what the request waits for may be there
func (io *asyncIO) notify() { io.a.pushEvent(io.slot) }

// ---------------------------------------------------------------- body

// readBody returns the next count bytes of the body: 0 with the bytes, or 1
// when the read is not finished (the scheduler resumes the request when it is)
// and block is false.
func (io *asyncIO) readBody(dst []byte, block bool) (n int, tooLarge bool, pending bool) {
	io.bodyMu.Lock()
	if io.job == nil {
		if io.bodyEnd || io.closing {
			io.bodyMu.Unlock()

			return 0, false, false
		}
		io.job = &asyncBodyJob{buf: make([]byte, len(dst)), done: make(chan struct{})}
		go io.runBody(io.job)
	}
	job := io.job
	io.bodyMu.Unlock()

	if block {
		<-job.done
	} else {
		select {
		case <-job.done:
		default:
			return 0, false, true
		}
	}

	io.bodyMu.Lock()
	io.job = nil
	io.bodyMu.Unlock()

	n = copy(dst, job.buf[:job.n])

	return n, job.tooLarge, false
}

// runBody is the loop of go_read_post, off the PHP thread
func (io *asyncIO) runBody(job *asyncBodyJob) {
	fc := io.fc
	count := len(job.buf)

	var rc *http.ResponseController
	if fc.requestBodyTimeout > 0 {
		rc = http.NewResponseController(fc.responseWriter)
	}

	var err error
	for job.n < count && err == nil {
		if rc != nil {
			_ = rc.SetReadDeadline(time.Now().Add(fc.requestBodyTimeout))
		}

		var n int
		n, err = fc.request.Body.Read(job.buf[job.n:])
		job.n += n
	}

	if rc != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		_ = rc.SetReadDeadline(time.Time{})
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		job.tooLarge = true
	}
	if job.n < count {
		io.bodyMu.Lock()
		io.bodyEnd = true
		io.bodyMu.Unlock()
	}

	close(job.done)
	io.notify()
}

// stopBody waits for a read in flight, cutting it short: net/http does not
// allow reading the body once the handler returned.
func (io *asyncIO) stopBody() {
	io.bodyMu.Lock()
	job := io.job
	io.bodyMu.Unlock()

	if job == nil {
		return
	}

	select {
	case <-job.done:
	default:
		_ = http.NewResponseController(io.fc.responseWriter).SetReadDeadline(time.Now())
		<-job.done
	}
}

// ------------------------------------------------------------- response

// write queues a piece of the response. It always accepts it: the caller
// waits afterwards if too much is queued, see blocked().
func (io *asyncIO) write(p []byte) (closed bool) {
	io.wmu.Lock()
	defer io.wmu.Unlock()

	if io.closing {
		return io.broken.Load()
	}

	if n := len(io.wq); n > 0 && io.wq[n-1].kind == 'd' && len(io.wq[n-1].data) < 32<<10 {
		io.wq[n-1].data = append(io.wq[n-1].data, p...)
	} else {
		io.wq = append(io.wq, asyncWriteOp{kind: 'd', data: append(make([]byte, 0, max(len(p), 512)), p...)})
	}
	io.wbytes += len(p)
	io.start()

	return io.broken.Load() || io.fc.clientHasClosed()
}

func (io *asyncIO) flush() bool {
	io.wmu.Lock()
	defer io.wmu.Unlock()

	if io.closing {
		return io.broken.Load()
	}

	io.wq = append(io.wq, asyncWriteOp{kind: 'f'})
	io.start()

	return io.broken.Load() || io.fc.clientHasClosed()
}

// start makes sure the writer runs. Must be called with wmu held.
func (io *asyncIO) start() {
	if !io.writing {
		io.writing = true
		go io.writeLoop()
	}
	io.wcond.Signal()
}

// blocked reports whether the request has to wait for its client, and arranges
// to be woken up when it does not any more.
func (io *asyncIO) blocked() bool {
	io.wmu.Lock()
	defer io.wmu.Unlock()

	if io.wbytes <= asyncWriteHighWater {
		return false
	}
	io.waiter = true

	return true
}

func (io *asyncIO) writeLoop() {
	fc := io.fc

	var controller *http.ResponseController

	for {
		io.wmu.Lock()
		for len(io.wq) == 0 {
			io.wcond.Wait()
		}
		op := io.wq[0]
		io.wq[0] = asyncWriteOp{}
		io.wq = io.wq[1:]
		wake := false
		if op.kind == 'd' {
			io.wbytes -= len(op.data)
			if io.waiter && io.wbytes <= asyncWriteHighWater {
				io.waiter = false
				wake = true
			}
		}
		io.wmu.Unlock()

		switch op.kind {
		case 'd':
			if !io.broken.Load() {
				if _, err := fc.responseWriter.Write(op.data); err != nil {
					io.broken.Store(true)
				}
			}
		case 'f':
			if !io.broken.Load() {
				if controller == nil {
					controller = http.NewResponseController(fc.responseWriter)
				}
				if err := controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
					io.broken.Store(true)
				}
			}
		case 'c':
			io.stopBody()
			fc.closeContextNow()

			return
		}

		if wake {
			io.notify()
		}
	}
}

// deferClose is called by closeContext: the response is closed once what is
// queued is written. It returns false when the caller has to close it itself.
func (io *asyncIO) deferClose() bool {
	io.wmu.Lock()
	defer io.wmu.Unlock()

	if io.closing {
		return true
	}
	io.closing = true

	if !io.writing {
		return false
	}

	io.wq = append(io.wq, asyncWriteOp{kind: 'c'})
	io.wcond.Signal()

	return true
}
