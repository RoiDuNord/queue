package main

import (
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queue struct {
	mu       sync.Mutex
	messages []string
	waiters  []chan string
}

var q = new(queue)

func main() {
	port := flag.Int("port", 8080, "Port to run server on")
	flag.Parse()

	mux := http.NewServeMux()
	mux.HandleFunc("/profession", handler)
	http.ListenAndServe(fmt.Sprintf(":%d", *port), mux)
}

func handler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPut:
		push(w, r)
	case http.MethodGet:
		pull(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func push(w http.ResponseWriter, r *http.Request) {
	msg := r.URL.Query().Get("v")
	if strings.TrimSpace(msg) == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	q.mu.Lock()
	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		q.mu.Unlock()

		ch <- msg
		w.WriteHeader(http.StatusOK)
		return
	}

	q.messages = append(q.messages, msg)
	q.mu.Unlock()

	w.WriteHeader(http.StatusOK)
}

func pull(w http.ResponseWriter, r *http.Request) {
	q.mu.Lock()
	if len(q.waiters) == 0 && len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		q.mu.Unlock()

		w.WriteHeader(http.StatusOK)
		w.Write([]byte(msg))
		return
	}
	q.mu.Unlock()

	timeoutStr := r.URL.Query().Get("timeout")

	if strings.TrimSpace(timeoutStr) == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	timeoutInt, err := strconv.Atoi(timeoutStr)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	timeout := time.Duration(timeoutInt) * time.Second
	t := time.NewTimer(timeout)

	waitCh := make(chan string, 1)

	q.mu.Lock()
	q.waiters = append(q.waiters, waitCh)
	q.mu.Unlock()

	select {
	case msg := <-waitCh:
		if !t.Stop() {
			<-t.C
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(msg))

	case <-t.C:
		q.mu.Lock()
		for i, ch := range q.waiters {
			if ch == waitCh {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		q.mu.Unlock()

		w.WriteHeader(http.StatusNotFound)
	}
}
