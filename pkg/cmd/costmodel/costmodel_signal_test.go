//go:build unix

package costmodel

import (
	"fmt"
	"net"
	"syscall"
	"testing"
	"time"
)

// TestExecuteStopsOnSIGTERM verifies that Execute shuts down cleanly when the
// process receives SIGTERM, including when Kubernetes is not enabled.
func TestExecuteStopsOnSIGTERM(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	result := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- r
			}
		}()
		result <- Execute(&Config{Port: port})
	}()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not start listening on %s", addr)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	select {
	case r := <-result:
		if r != nil {
			t.Fatalf("Execute did not shut down cleanly: %v", r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Execute did not return after SIGTERM")
	}
}
