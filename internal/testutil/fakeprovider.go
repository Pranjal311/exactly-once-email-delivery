package testutil

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"emailcamp/internal/providerclient"
)

// Action tells the fake provider how to treat one /send call.
type Action int

// Fault actions.
const (
	OK                 Action = iota
	ServerError               // 500, nothing sent
	TimeoutAfterAccept        // email sent, caller gets a timeout
	// Block: email sent, response held until Release, ignoring the caller's
	// deadline. Models a worker that is stalled (GC pause, SIGSTOP, network
	// partition) while holding a successful answer: the classic zombie.
	Block
)

// SentEmail is a ground-truth record.
type SentEmail struct {
	MessageID string
	Key       string
	Ref       string
	To        string
	At        time.Time
}

// FakeProvider mimics the provider contract in memory: Idempotency-Key
// dedupe for Window, a ground-truth log, and scripted faults.
type FakeProvider struct {
	Window time.Duration

	mu     sync.Mutex
	sent   []SentEmail
	keys   map[string]keyEntry
	script func(key, ref string, call int) Action
	calls  map[string]int
	block  chan struct{}
	seq    atomic.Int64
	// Hook runs after an email is recorded (used to simulate a crash).
	Hook func(ref string, call int)
}

type keyEntry struct {
	msgID string
	at    time.Time
}

// NewFakeProvider returns a provider with a 10-minute dedupe window.
func NewFakeProvider() *FakeProvider {
	return &FakeProvider{Window: 10 * time.Minute, keys: map[string]keyEntry{}, calls: map[string]int{}, block: make(chan struct{})}
}

// Script sets the per-call fault function (call counts from 1 per ref).
func (f *FakeProvider) Script(fn func(key, ref string, call int) Action) {
	f.mu.Lock()
	f.script = fn
	f.mu.Unlock()
}

// Release unblocks every Block call.
func (f *FakeProvider) Release() { close(f.block) }

// ExpireKeys makes every remembered key older than the dedupe window.
func (f *FakeProvider) ExpireKeys() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, v := range f.keys {
		v.at = v.at.Add(-f.Window - time.Second)
		f.keys[k] = v
	}
}

// Sent returns a copy of the ground-truth log.
func (f *FakeProvider) Sent() []SentEmail {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]SentEmail(nil), f.sent...)
}

// CountByRef returns emails actually sent per ref.
func (f *FakeProvider) CountByRef() map[string]int {
	out := map[string]int{}
	for _, s := range f.Sent() {
		out[s.Ref]++
	}
	return out
}

// Send implements send.Provider.
func (f *FakeProvider) Send(ctx context.Context, key string, req providerclient.SendRequest) (providerclient.SendResponse, error) {
	ref := req.Metadata["ref"]
	f.mu.Lock()
	f.calls[ref]++
	call := f.calls[ref]
	action := OK
	if f.script != nil {
		action = f.script(key, ref, call)
	}
	if action == ServerError {
		f.mu.Unlock()
		return providerclient.SendResponse{}, &providerclient.StatusError{Code: 500, Body: "simulated"}
	}
	now := time.Now()
	var msgID string
	replayed := false
	if e, ok := f.keys[key]; ok && key != "" && now.Sub(e.at) < f.Window {
		msgID, replayed = e.msgID, true
	} else {
		msgID = "msg-" + strconv.FormatInt(f.seq.Add(1), 10)
		if key != "" {
			f.keys[key] = keyEntry{msgID: msgID, at: now}
		}
		f.sent = append(f.sent, SentEmail{MessageID: msgID, Key: key, Ref: ref, To: req.To, At: now})
	}
	hook := f.Hook
	f.mu.Unlock()
	if hook != nil && !replayed {
		hook(ref, call)
	}
	switch action {
	case TimeoutAfterAccept:
		return providerclient.SendResponse{}, context.DeadlineExceeded
	case Block:
		<-f.block
	}
	return providerclient.SendResponse{MessageID: msgID, Replayed: replayed}, nil
}

// LookupByRef implements send.Provider.
func (f *FakeProvider) LookupByRef(_ context.Context, ref string) ([]providerclient.Message, error) {
	var out []providerclient.Message
	for _, s := range f.Sent() {
		if s.Ref == ref {
			out = append(out, providerclient.Message{MessageID: s.MessageID, IdempotencyKey: s.Key, Ref: ref, SentAt: s.At})
		}
	}
	return out, nil
}

// ErrBoom is a generic injected failure.
var ErrBoom = errors.New("boom")
