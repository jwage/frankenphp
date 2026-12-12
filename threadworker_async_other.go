//go:build !unix

package frankenphp

import "errors"

// async worker mode needs POSIX pipes and poll()
type asyncThread struct{}

func (*asyncThread) stop()          {}
func (*asyncThread) closeInFlight() {}

func startAsyncSupport(opts []workerOpt) error {
	for _, o := range opts {
		if o.concurrency > 1 {
			return errors.New("concurrency > 1 is not supported on this platform")
		}
	}

	return nil
}

func asyncConcurrencyError(w workerOpt) error { return nil }

const maxWorkerConcurrency = 4096

type asyncIO struct{}

func (*asyncIO) deferClose() bool  { return false }
func (*asyncIO) stopBody()         {}
func (*asyncIO) write([]byte) bool { return false }
func (*asyncIO) flush() bool       { return false }
