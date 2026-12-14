package frankenphp_test

import (
	"bufio"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dunglas/frankenphp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The async worker mode needs a PHP with the IO provider API. Without it the
// worker is refused at startup, and these tests are skipped.
func startAsyncWorker(t *testing.T, script string, threads, concurrency int) http.HandlerFunc {
	t.Helper()

	err := frankenphp.Init(
		frankenphp.WithLogger(nil),
		frankenphp.WithPhpIni(map[string]string{"display_errors": "0"}),
		frankenphp.WithNumThreads(threads+1),
		frankenphp.WithWorkers("async", testDataDir+script, threads, frankenphp.WithWorkerConcurrency(concurrency)),
	)
	if err != nil && strings.Contains(err.Error(), "IO provider API") {
		t.Skip(err)
	}
	require.NoError(t, err)

	return func(w http.ResponseWriter, r *http.Request) {
		req, err := frankenphp.NewRequestWithContext(r, frankenphp.WithRequestDocumentRoot(testDataDir, false))
		assert.NoError(t, err)
		_ = frankenphp.ServeHTTP(w, req)
	}
}

type asyncReply struct {
	ID            int    `json:"id"`
	GetID         int    `json:"get_id"`
	URIOK         bool   `json:"uri_ok"`
	URI           string `json:"uri"`
	Precision     string `json:"precision"`
	Post          string `json:"post"`
	PostAfter     string `json:"post_after"`
	Buffered      string `json:"buffered"`
	ServerGetSize int    `json:"server_get_count"`
}

func asyncGet(handler http.HandlerFunc, url string, body string) (*http.Response, string) {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(http.MethodGet, url, nil)
	} else {
		req = httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "text/plain")
	}
	w := httptest.NewRecorder()
	handler(w, req)
	resp := w.Result()
	b, _ := io.ReadAll(resp.Body)

	return resp, string(b)
}

// N requests that each wait 300 ms overlap on one thread: the total is about one wait.
func TestAsyncWorkerRequestsOverlap(t *testing.T) {
	const (
		n    = 32
		wait = 300
	)
	handler := startAsyncWorker(t, "async/worker.php", 1, n)
	defer frankenphp.Shutdown()

	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Go(func() {
			resp, body := asyncGet(handler, fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=%d", i, wait), "")
			assert.Equal(t, 200, resp.StatusCode)
			assert.Contains(t, body, fmt.Sprintf(`"id":%d,`, i))
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	// serial would be n * wait = 9.6 s
	assert.Less(t, elapsed, 1500*time.Millisecond, "%d requests of %d ms on one thread took %s", n, wait, elapsed)
	assert.GreaterOrEqual(t, elapsed, wait*time.Millisecond)
}

// Each request sees its own superglobals, request body, ini values, output
// buffers, headers and shutdown functions, whatever the others do meanwhile.
func TestAsyncWorkerRequestIsolation(t *testing.T) {
	const n = 48
	handler := startAsyncWorker(t, "async/worker.php", 2, 32)
	defer frankenphp.Shutdown()

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			// staggered waits make the requests finish out of order
			ms := 100 + (i*37)%200
			body := fmt.Sprintf("post-body-%d", i)
			resp, out := asyncGet(handler, fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=%d&x=%d", i, ms, i), body)
			assert.Equal(t, 200, resp.StatusCode)
			assert.Equal(t, fmt.Sprint(i), resp.Header.Get("X-Request-Id"), "header of another request")

			jsonPart, shutdownPart, found := strings.Cut(out, "|shutdown")
			assert.True(t, found, "the shutdown function of the request did not run: %q", out)
			assert.Equal(t, fmt.Sprint(i), shutdownPart, "shutdown function of another request")

			var r asyncReply
			require.NoError(t, json.Unmarshal([]byte(jsonPart), &r), out)
			assert.Equal(t, i, r.ID)
			assert.Equal(t, i, r.GetID, "$_GET of another request")
			assert.True(t, r.URIOK)
			assert.Contains(t, r.URI, fmt.Sprintf("id=%d&", i))
			assert.Equal(t, fmt.Sprint(3+i%12), r.Precision, "ini value of another request")
			assert.Equal(t, body, r.Post)
			assert.Equal(t, fmt.Sprintf("ob%d", i), r.Buffered, "output buffer of another request")
			assert.Equal(t, 3, r.ServerGetSize)
		})
	}
	wg.Wait()

	// nothing leaked into the worker: a request that arrives alone sees defaults
	resp, out := asyncGet(handler, "http://example.com/async/worker.php?id=1000&ms=0", "")
	assert.Equal(t, 200, resp.StatusCode)
	assert.Contains(t, out, `"id":1000`)
	assert.Contains(t, out, fmt.Sprintf(`"precision":"%d"`, 3+1000%12))
}

// A request that throws or calls exit() ends alone: the others of its thread finish.
func TestAsyncWorkerErrorsDoNotKillOtherRequests(t *testing.T) {
	handler := startAsyncWorker(t, "async/worker.php", 1, 16)
	defer frankenphp.Shutdown()

	var wg sync.WaitGroup
	results := make([]string, 10)
	codes := make([]int, 10)
	for i := range 10 {
		wg.Go(func() {
			url := fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=300", i)
			switch i {
			case 3:
				url += "&fail=1"
			case 6:
				url += "&exit=1"
			}
			resp, body := asyncGet(handler, url, "")
			codes[i], results[i] = resp.StatusCode, body
		})
	}
	wg.Wait()

	for i := range 10 {
		switch i {
		case 3:
			assert.Equal(t, 500, codes[i], "the request that threw")
		case 6:
			assert.Equal(t, 200, codes[i])
			assert.Equal(t, "bye 6", results[i])
		default:
			assert.Equal(t, 200, codes[i], "request %d: %s", i, results[i])
			assert.Contains(t, results[i], fmt.Sprintf(`"id":%d,`, i), "request %d was hurt by the failing one", i)
		}
	}

	// the thread restarted its worker script after the exception and serves again
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, body := asyncGet(handler, "http://example.com/async/worker.php?id=77&ms=1", "")
		if resp.StatusCode == 200 && strings.Contains(body, `"id":77,`) {
			break
		}
		require.True(t, time.Now().Before(deadline), "no healthy worker after an exception: %d %s", resp.StatusCode, body)
		time.Sleep(50 * time.Millisecond)
	}
}

// Shutdown() waits for the requests in flight, each one is answered in full.
func TestAsyncWorkerGracefulStopWithRequestsInFlight(t *testing.T) {
	const n = 8
	handler := startAsyncWorker(t, "async/worker.php", 1, n)

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			resp, body := asyncGet(handler, fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=600", i), "")
			assert.Equal(t, 200, resp.StatusCode)
			assert.Contains(t, body, fmt.Sprintf(`"id":%d,`, i), "an in flight request was cut by Shutdown()")
		})
	}

	// all of them are waiting inside PHP
	time.Sleep(250 * time.Millisecond)
	start := time.Now()
	frankenphp.Shutdown()
	waited := time.Since(start)
	wg.Wait()

	assert.GreaterOrEqual(t, waited, 200*time.Millisecond, "Shutdown() did not wait for the requests")
	assert.Less(t, waited, 5*time.Second)
}

func serveAsync(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	return srv.Listener.Addr().String()
}

// fastRequestsComplete runs n quick requests and fails if they do not all
// finish within the limit.
func fastRequestsComplete(t *testing.T, addr string, n int, limit time.Duration) {
	t.Helper()

	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := http.Client{Timeout: 5 * time.Second}
			resp, err := client.Get(fmt.Sprintf("http://%s/async/worker.php?id=%d&ms=2", addr, i))
			if assert.NoError(t, err) {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				var r asyncReply
				js, _, _ := strings.Cut(string(b), "|shutdown")
				assert.NoError(t, json.Unmarshal([]byte(js), &r))
				assert.Equal(t, i, r.ID)
			}
		}()
	}
	wg.Wait()
	assert.Less(t, time.Since(start), limit, "the other requests were held up")
}

// A client that sends its body slowly stalls its own request, not the thread.
func TestAsyncWorkerSlowRequestBody(t *testing.T) {
	handler := startAsyncWorker(t, "async/worker.php", 1, 8)
	defer frankenphp.Shutdown()
	addr := serveAsync(t, handler)

	body := strings.Repeat("0123456789", 100)
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()

	_, err = fmt.Fprintf(conn, "POST /async/worker.php?len=1 HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s", len(body), body[:100])
	require.NoError(t, err)

	// half the body is missing: with one worker thread, every other request
	// would wait for it if reading the body blocked the thread
	time.Sleep(200 * time.Millisecond)
	fastRequestsComplete(t, addr, 16, 1500*time.Millisecond)

	_, err = io.WriteString(conn, body[100:])
	require.NoError(t, err)

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	b, _ := io.ReadAll(resp.Body)
	sum := md5.Sum([]byte(body))
	assert.Equal(t, fmt.Sprintf("%d:%s", len(body), hex.EncodeToString(sum[:])), string(b))
}

// A client that reads its response slowly stalls its own request, not the thread.
func TestAsyncWorkerSlowReadingClient(t *testing.T) {
	handler := startAsyncWorker(t, "async/worker.php", 1, 8)
	defer frankenphp.Shutdown()
	addr := serveAsync(t, handler)

	const mb = 24
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.(*net.TCPConn).SetReadBuffer(16<<10))

	_, err = fmt.Fprintf(conn, "GET /async/worker.php?big=%d HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", mb)
	require.NoError(t, err)

	// it reads nothing: the response piles up far beyond any socket buffer
	time.Sleep(500 * time.Millisecond)
	fastRequestsComplete(t, addr, 16, 1500*time.Millisecond)

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	n, err := io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	assert.Equal(t, int64(mb<<20+3), n)
}

func asyncBootID(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	resp, body := asyncGet(handler, "http://example.com/async/worker.php?boot=1", "")
	require.Equal(t, 200, resp.StatusCode)

	return body
}

// An exception a handler does not catch ends that request only: the worker
// script keeps running.
func TestAsyncWorkerUncaughtExceptionKeepsTheWorker(t *testing.T) {
	handler := startAsyncWorker(t, "async/worker.php", 1, 4)
	defer frankenphp.Shutdown()

	boot := asyncBootID(t, handler)

	var wg sync.WaitGroup
	codes := make([]int, 4)
	for i := range 4 {
		wg.Go(func() {
			url := fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=100", i)
			if i == 1 {
				url += "&fail=1"
			}
			resp, _ := asyncGet(handler, url, "")
			codes[i] = resp.StatusCode
		})
	}
	wg.Wait()

	assert.Equal(t, []int{200, 500, 200, 200}, codes)
	assert.Equal(t, boot, asyncBootID(t, handler), "the worker script was restarted")
}

// A fatal error ends the worker script: requests in flight finish, the ones
// that arrive meanwhile are served by the restarted script, none is lost.
func TestAsyncWorkerFatalErrorLosesNoOtherRequest(t *testing.T) {
	handler := startAsyncWorker(t, "async/worker.php", 1, 8)
	defer frankenphp.Shutdown()

	boot := asyncBootID(t, handler)

	const n = 20
	var wg sync.WaitGroup
	codes := make([]int, n)
	bodies := make([]string, n)
	for i := range n {
		wg.Go(func() {
			if i >= 4 {
				// arrive while the thread drains after the fatal error
				time.Sleep(time.Duration(100+i*10) * time.Millisecond)
			}
			url := fmt.Sprintf("http://example.com/async/worker.php?id=%d&ms=300", i)
			if i == 3 {
				url = "http://example.com/async/worker.php?id=3&ms=80&fatal=1"
			}
			resp, body := asyncGet(handler, url, "")
			codes[i], bodies[i] = resp.StatusCode, body
		})
	}
	wg.Wait()

	for i := range n {
		if i == 3 {
			assert.Equal(t, 500, codes[i], "the request with the fatal error")
			continue
		}
		assert.Equal(t, 200, codes[i], "request %d: %s", i, bodies[i])
		assert.Contains(t, bodies[i], fmt.Sprintf(`"id":%d,`, i))
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		if resp, body := asyncGet(handler, "http://example.com/async/worker.php?boot=1", ""); resp.StatusCode == 200 {
			assert.NotEqual(t, boot, body, "the worker script was not restarted after a fatal error")

			break
		}
		require.True(t, time.Now().Before(deadline))
		time.Sleep(50 * time.Millisecond)
	}
}

// Without the IO provider API a worker with concurrency above 1 is refused at
// startup with an error that says why; with them there is nothing to check.
func TestAsyncWorkerRefusedWithoutHooks(t *testing.T) {
	err := frankenphp.Init(
		frankenphp.WithLogger(nil),
		frankenphp.WithNumThreads(2),
		frankenphp.WithWorkers("async", testDataDir+"async/worker.php", 1, frankenphp.WithWorkerConcurrency(4)),
	)
	if err == nil {
		frankenphp.Shutdown()
		t.Skip("this PHP has the IO provider API")
	}

	assert.ErrorContains(t, err, "IO provider API")
	assert.ErrorContains(t, err, "concurrency")
}
