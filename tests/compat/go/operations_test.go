package main

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLedgerReusesConnectionAcrossRetryAndNextPublish(t *testing.T) {
	var connections, requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			http.Error(w, "E_NO_BROKER", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "OK")
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	for _, body := range []string{"first", "second"} {
		if err := publishWithRetry(server.Client(), strings.TrimPrefix(server.URL, "http://"), "test", body, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 3 || connections.Load() != 1 {
		t.Fatalf("expected 3 requests over 1 connection, got %d requests over %d connections", requests.Load(), connections.Load())
	}
}
