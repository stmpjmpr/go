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

type publishedMessage struct{ channel, text string }

// messageServer answers a subscribe request without a timetoken at once, and holds the others until
// there is a newer message on their channel.
type messageServer struct {
	mu           sync.Mutex
	published    []publishedMessage
	changed      chan struct{} // closed when a message is published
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
	channel := strings.Split(r.URL.Path, "/")[4]
	timetoken, _ := strconv.Atoi(r.URL.Query().Get("tt"))
	for {
		published, changed := s.state()
		messages := []map[string]string{}
		if timetoken != 0 {
			for _, message := range published[timetoken-firstMessageTimetoken:] {
				if message.channel == channel {
					messages = append(messages, map[string]string{"c": channel, "d": message.text})
				}
			}
		}
		if timetoken == 0 || len(messages) > 0 {
			json.NewEncoder(w).Encode(map[string]any{
				"t": map[string]any{"t": strconv.Itoa(firstMessageTimetoken + len(published)), "r": 1},
				"m": messages,
			})
			return
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

func (s *messageServer) state() (published []publishedMessage, changed <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.published, s.changed
}

func (s *messageServer) publish(channel string, texts ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, text := range texts {
		s.published = append(s.published, publishedMessage{channel, text})
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

// workerClient is a client of a messageServer that notes the messages it delivers to the app.
type workerClient struct {
	*PubNub
	server    *messageServer
	delivered chan string
	gaveUp    atomic.Bool // whether it has disconnected after its last reconnection attempt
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

	reconnection := c.subscriptionManager.reconnectionManager
	giveUp := reconnection.OnMaxReconnectionExhaustion
	reconnection.HandleOnMaxReconnectionExhaustion(func() {
		giveUp()
		c.gaveUp.Store(true)
	})

	listener := NewListener()
	c.AddListener(listener)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-listener.Status:
			case message := <-listener.Message:
				c.delivered <- message.Message.(string)
			case <-done:
				return
			}
		}
	}()
	return c
}

func (c *workerClient) subscribe(channel string) {
	c.Subscribe().Channels([]string{channel}).Execute()
}

func (c *workerClient) next(t *testing.T) string {
	t.Helper()
	select {
	case message := <-c.delivered:
		return message
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the client delivers no more messages")
		return ""
	}
}

// waitUntilQuiet skips messages until none has arrived for a while: what was on its way to the listener.
func (c *workerClient) waitUntilQuiet() {
	for {
		select {
		case <-c.delivered:
		case <-time.After(100 * time.Millisecond):
			return
		}
	}
}

// publishUntil publishes this message on the channel, again and again, until the client delivers one
// that is wanted. What is published before the client has connected does not reach it.
func (c *workerClient) publishUntil(t *testing.T, channel, text string, wanted func(string) bool) {
	t.Helper()
	again := time.NewTicker(5 * time.Millisecond)
	defer again.Stop()
	deadline := time.After(5 * time.Second)
	c.server.publish(channel, text)
	for {
		select {
		case message := <-c.delivered:
			if wanted(message) {
				return
			}
		case <-again.C:
			c.server.publish(channel, text)
		case <-deadline:
			require.FailNow(t, "the client delivers no messages", "waited for %q", text)
		}
	}
}

// requireDelivers waits until the client delivers this message, and skips others.
func (c *workerClient) requireDelivers(t *testing.T, text string) {
	t.Helper()
	c.publishUntil(t, "channel", text, func(message string) bool { return message == text })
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

// receiveFirstOf subscribes, has many messages arrive together, and returns the others as soon as the
// client has delivered one. Mostly it still handles them then.
func (c *workerClient) receiveFirstOf(t *testing.T, name string) map[string]bool {
	t.Helper()
	c.subscribe("channel")
	c.requireDelivers(t, "before "+name)
	batch := make([]string, 200)
	others := map[string]bool{}
	for i := range batch {
		batch[i] = fmt.Sprintf("%s, message %d", name, i)
		others[batch[i]] = true
	}
	c.server.publish("channel", batch...)
	for len(others) == len(batch) {
		delete(others, c.next(t))
	}
	return others
}

// unsubscribeDuringDelivery unsubscribes on the first of many messages that arrive together. Mostly
// the message worker then sees that nothing is subscribed any more, and ends by itself.
func (c *workerClient) unsubscribeDuringDelivery(t *testing.T, name string) {
	t.Helper()
	c.receiveFirstOf(t, name)
	c.Unsubscribe().Channels([]string{"channel"}).Execute()
}

// useUpReconnectionAttempts has the only attempt fail, and waits until the client has disconnected.
func (c *workerClient) useUpReconnectionAttempts(t *testing.T) {
	t.Helper()
	c.server.timeStatuses <- http.StatusInternalServerError
	require.Eventually(t, c.gaveUp.Load, 5*time.Second, time.Millisecond, "the client did not give up")
}

func TestSubscribeAfterTheLastReconnectionAttemptDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNLinearPolicy)
	c.subscribe("channel")
	c.useUpReconnectionAttempts(t)

	c.subscribe("channel")

	c.requireDelivers(t, "after")
	c.requireDestroyEnds(t)
}

func TestSubscribeAfterTheLastReconnectionAttemptWithoutSubscriptionsDeliversMessages(t *testing.T) {
	for range 20 {
		c := newWorkerClient(t, PNLinearPolicy)
		c.unsubscribeDuringDelivery(t, "batch")
		c.useUpReconnectionAttempts(t)

		c.subscribe("channel")

		c.requireDelivers(t, "after")
		c.requireDestroyEnds(t)
	}
}

func TestSubscribeAfterUnsubscribingDuringDeliveryDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNNonePolicy)
	for round := range 20 {
		c.unsubscribeDuringDelivery(t, fmt.Sprintf("batch %d", round))

		c.subscribe("channel")

		c.requireDelivers(t, fmt.Sprintf("after batch %d", round))
		c.UnsubscribeAll()
	}
	c.requireDestroyEnds(t)
}

func TestSubscribeDirectlyAfterUnsubscribeAllDeliversMessages(t *testing.T) {
	c := newWorkerClient(t, PNNonePolicy)
	for round := range 20 {
		for range 20 {
			c.subscribe("channel")
			c.UnsubscribeAll()
		}

		c.subscribe("channel")

		c.requireDelivers(t, fmt.Sprintf("after round %d", round))
		c.UnsubscribeAll()
	}
	c.requireDestroyEnds(t)
}

func TestSubscribeToAnotherChannelDeliversNothingFromBefore(t *testing.T) {
	for _, tc := range []struct {
		name        string
		unsubscribe func(*workerClient)
	}{
		{"Unsubscribe", func(c *workerClient) { c.Unsubscribe().Channels([]string{"channel"}).Execute() }},
		{"UnsubscribeAll", func(c *workerClient) { c.UnsubscribeAll() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 5 {
				c := newWorkerClient(t, PNNonePolicy)
				c.receiveFirstOf(t, "batch")
				tc.unsubscribe(c)
				c.waitUntilQuiet()

				c.subscribe("another")

				var first string
				c.publishUntil(t, "another", "after", func(message string) bool {
					first = message
					return true
				})
				require.Equal(t, "after", first)
				c.requireDestroyEnds(t)
			}
		})
	}
}

func TestUnsubscribeFromAnotherChannelDuringDeliveryDeliversTheRest(t *testing.T) {
	for range 20 {
		c := newWorkerClient(t, PNNonePolicy)
		missing := c.receiveFirstOf(t, "batch")

		c.Unsubscribe().Channels([]string{"another"}).Execute()

		for len(missing) > 0 {
			delete(missing, c.next(t))
		}
		c.requireDestroyEnds(t)
	}
}

// The client goes on from the timetoken behind the messages that it has received already, so they do
// not come again.
func TestSubscribeAfterTheClientDisconnectedDuringDeliveryDeliversTheRest(t *testing.T) {
	for range 20 {
		c := newWorkerClient(t, PNNonePolicy)
		missing := c.receiveFirstOf(t, "batch")
		c.subscriptionManager.Disconnect()

		c.subscribe("channel")

		for len(missing) > 0 {
			delete(missing, c.next(t))
		}
		c.requireDestroyEnds(t)
	}
}
