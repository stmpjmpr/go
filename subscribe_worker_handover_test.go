package pubnub

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const firstMessageTimetoken = 17000000000000000

// messageServer delivers what is published to every subscribe request. It answers a request without
// a timetoken at once, and holds the others until there is a message that is newer.
type messageServer struct {
	mu           sync.Mutex
	published    []string
	changed      chan struct{} // closed when a message is published
	held         atomic.Int32  // how many subscribe requests wait for a message
	timeStatuses chan int      // each request for the time waits for the status of its answer
}

func (s *messageServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/v2/subscribe/"):
		s.subscribe(w, r)
	case strings.HasPrefix(r.URL.Path, "/time/"):
		select {
		case status := <-s.timeStatuses:
			w.WriteHeader(status)
			fmt.Fprint(w, `[17000000000000000]`)
		case <-r.Context().Done():
		}
	}
}

func (s *messageServer) subscribe(w http.ResponseWriter, r *http.Request) {
	timetoken, _ := strconv.Atoi(r.URL.Query().Get("tt"))
	if timetoken == 0 {
		published, _ := s.state()
		writeMessages(w, nil, len(published))
		return
	}

	s.held.Add(1)
	defer s.held.Add(-1)
	seen := timetoken - firstMessageTimetoken
	for {
		published, changed := s.state()
		if len(published) > seen {
			writeMessages(w, published[seen:], len(published))
			return
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

func (s *messageServer) state() (published []string, changed <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.published, s.changed
}

func (s *messageServer) publish(messages ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.published = append(s.published, messages...)
	close(s.changed)
	s.changed = make(chan struct{})
}

// writeMessages answers a subscribe request with the timetoken that follows the first seen messages.
func writeMessages(w http.ResponseWriter, messages []string, seen int) {
	list := []map[string]string{}
	for _, message := range messages {
		list = append(list, map[string]string{"c": "channel", "d": message})
	}
	json.NewEncoder(w).Encode(map[string]any{
		"t": map[string]any{"t": strconv.Itoa(firstMessageTimetoken + seen), "r": 1},
		"m": list,
	})
}

// workerClient is a client of a messageServer that notes the messages it delivers to the app.
type workerClient struct {
	*PubNub
	server    *messageServer
	delivered chan string
	gaveUp    atomic.Bool // whether its reconnection attempts are used up
}

// newWorkerClient returns a client that gives up after one reconnection attempt, if it has a policy.
func newWorkerClient(t *testing.T, policy ReconnectionPolicy) *workerClient {
	server := &messageServer{changed: make(chan struct{}), timeStatuses: make(chan int, 1)}
	srv := httptest.NewServer(server)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})

	cfg := NewConfigWithUserId(UserId("user"))
	cfg.SubscribeKey = "sub-key"
	cfg.Origin = strings.TrimPrefix(srv.URL, "http://")
	cfg.Secure = false
	cfg.SuppressLeaveEvents = true
	cfg.UseHTTP2 = false // or each change of subscriptions opens new connections, until no port is left
	cfg.PNReconnectionPolicy = policy
	cfg.MaximumReconnectionRetries = 1
	c := &workerClient{PubNub: NewPubNub(cfg), server: server, delivered: make(chan string, 1000)}

	listener := NewListener()
	c.AddListener(listener)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case status := <-listener.Status:
				if status.Category == PNReconnectionAttemptsExhausted {
					c.gaveUp.Store(true)
				}
			case message := <-listener.Message:
				c.delivered <- message.Message.(string)
			case <-done:
				return
			}
		}
	}()
	return c
}

func (c *workerClient) subscribe() {
	c.Subscribe().Channels([]string{"channel"}).Execute()
}

// waitFor returns whether the client delivers this message within the limit. It skips others.
func (c *workerClient) waitFor(text string, limit time.Duration) bool {
	end := time.After(limit)
	for {
		select {
		case message := <-c.delivered:
			if message == text {
				return true
			}
		case <-end:
			return false
		}
	}
}

// requireDelivers publishes this message until the client delivers it: a message that is published
// before the client has connected does not reach it.
func (c *workerClient) requireDelivers(t *testing.T, text string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		c.server.publish(text)
		if c.waitFor(text, 5*time.Millisecond) {
			return
		}
	}
	require.FailNow(t, "the client delivers no messages", "waited for %q", text)
}

func (c *workerClient) requireDestroyEnds(t *testing.T) {
	t.Helper()
	ended := make(chan struct{})
	go func() {
		c.Destroy()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Destroy does not return")
	}
}

// unsubscribeDuringDelivery subscribes and unsubscribes again on the first of many messages that
// arrive together. Mostly the client still handles the others then, and its message worker sees that
// nothing is subscribed any more and ends by itself.
func (c *workerClient) unsubscribeDuringDelivery(t *testing.T, name string) {
	t.Helper()
	c.subscribe()
	require.Eventually(t, func() bool { return c.server.held.Load() > 0 }, 5*time.Second, time.Millisecond,
		"no subscribe request waits for messages")
	batch := make([]string, 50)
	for i := range batch {
		batch[i] = fmt.Sprintf("%s, message %d", name, i)
	}
	c.server.publish(batch...)
	require.True(t, c.waitFor(batch[0], 5*time.Second), "%s does not arrive", name)
	c.Unsubscribe().Channels([]string{"channel"}).Execute()
}

// useUpReconnectionAttempts has the only attempt fail, and waits until the client has given up.
func (c *workerClient) useUpReconnectionAttempts(t *testing.T) {
	t.Helper()
	c.server.timeStatuses <- http.StatusInternalServerError
	require.Eventually(t, func() bool { return c.gaveUp.Load() }, 5*time.Second, time.Millisecond,
		"the client did not give up")
	time.Sleep(50 * time.Millisecond) // until it has also disconnected, which it does not report
}

func TestSubscribeAfterTheLastReconnectionAttemptDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNLinearPolicy)
	c.subscribe()
	c.useUpReconnectionAttempts(t)

	c.subscribe()

	c.requireDelivers(t, "after")
	c.requireDestroyEnds(t)
}

func TestSubscribeAfterTheLastReconnectionAttemptWithoutSubscriptionsDeliversMessages(t *testing.T) {
	for range 20 {
		c := newWorkerClient(t, PNLinearPolicy)
		c.unsubscribeDuringDelivery(t, "batch")
		c.useUpReconnectionAttempts(t)

		c.subscribe()

		c.requireDelivers(t, "after")
		c.requireDestroyEnds(t)
	}
}

func TestSubscribeAfterUnsubscribingDuringDeliveryDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNNonePolicy)
	for round := range 20 {
		c.unsubscribeDuringDelivery(t, fmt.Sprintf("batch %d", round))

		c.subscribe()

		c.requireDelivers(t, fmt.Sprintf("after batch %d", round))
		c.UnsubscribeAll()
	}
	c.requireDestroyEnds(t)
}

func TestSubscribeDirectlyAfterUnsubscribeAllDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNNonePolicy)
	for round := range 20 {
		for range 20 {
			c.subscribe()
			c.UnsubscribeAll()
		}

		c.subscribe()

		c.requireDelivers(t, fmt.Sprintf("after round %d", round))
		c.UnsubscribeAll()
	}
	c.requireDestroyEnds(t)
}
