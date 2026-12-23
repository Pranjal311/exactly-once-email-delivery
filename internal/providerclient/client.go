// Package providerclient is the HTTP client for the external email provider,
// plus the HMAC webhook signature scheme it uses (the "provider SDK").
package providerclient

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// SendRequest is the provider's POST /send body. Metadata is echoed back on
// every webhook for that message (like SendGrid custom_args / Mailgun
// user-variables); we put our recipient id in it as "ref".
type SendRequest struct {
	To       string            `json:"to"`
	Subject  string            `json:"subject"`
	Body     string            `json:"body"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// SendResponse is the provider's 200 body.
type SendResponse struct {
	MessageID string `json:"message_id"`
	Replayed  bool   `json:"replayed"` // true when deduplicated by Idempotency-Key
}

// Message is one entry of the provider's message lookup API.
type Message struct {
	MessageID      string    `json:"message_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Ref            string    `json:"ref"`
	SentAt         time.Time `json:"sent_at"`
}

// StatusError is a definite HTTP answer from the provider. A 5xx from the
// provider means "nothing was sent" (provider contract); anything that is
// NOT a StatusError (timeout, connection reset) is UNCERTAIN: the provider
// may or may not have sent the email.
type StatusError struct {
	Code int
	Body string
}

func (e *StatusError) Error() string { return fmt.Sprintf("provider returned %d: %s", e.Code, e.Body) }

// IsUncertain reports whether err leaves the outcome of a send unknown.
func IsUncertain(err error) bool {
	var se *StatusError
	return err != nil && !errors.As(err, &se)
}

// IsPermanent reports a 4xx (other than 408/429): retrying cannot help.
func IsPermanent(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Code >= 400 && se.Code < 500 && se.Code != 408 && se.Code != 429
}

// Client calls the provider.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// New returns a client with a connection pool sized for high fan-out.
func New(baseURL string) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 512
	tr.MaxIdleConnsPerHost = 512
	tr.IdleConnTimeout = 90 * time.Second
	// No client-wide timeout: every call carries a context deadline derived
	// from the caller's lease.
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Transport: tr}}
}

// Send posts one email. ctx must carry the deadline.
func (c *Client) Send(ctx context.Context, idempotencyKey string, req SendRequest) (SendResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return SendResponse{}, err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/send", bytes.NewReader(body))
	if err != nil {
		return SendResponse{}, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		hreq.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := c.HTTP.Do(hreq)
	if err != nil {
		return SendResponse{}, fmt.Errorf("send: %w", err) // uncertain
	}
	defer resp.Body.Close()
	rb, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return SendResponse{}, fmt.Errorf("read send response: %w", err) // uncertain
	}
	if resp.StatusCode != http.StatusOK {
		return SendResponse{}, &StatusError{Code: resp.StatusCode, Body: string(rb)}
	}
	var out SendResponse
	if err := json.Unmarshal(rb, &out); err != nil || out.MessageID == "" {
		return SendResponse{}, fmt.Errorf("bad send response %q: %v", rb, err) // uncertain
	}
	return out, nil
}

// LookupByRef asks the provider which messages it actually sent carrying
// metadata ref=ref (the analogue of SendGrid's Email Activity API). Used to
// resolve the uncertain window.
func (c *Client) LookupByRef(ctx context.Context, ref string) ([]Message, error) {
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/messages?ref="+url.QueryEscape(ref), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(hreq)
	if err != nil {
		return nil, fmt.Errorf("lookup: %w", err)
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, &StatusError{Code: resp.StatusCode, Body: string(rb)}
	}
	var out []Message
	if err := json.Unmarshal(rb, &out); err != nil {
		return nil, fmt.Errorf("decode lookup: %w", err)
	}
	return out, nil
}

// Webhook headers.
const (
	HeaderSignature = "X-Provider-Signature"
	HeaderTimestamp = "X-Provider-Timestamp"
)

// Sign returns hex(HMAC-SHA256(secret, timestamp + "." + body)).
func Sign(secret []byte, timestamp int64, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(strconv.FormatInt(timestamp, 10)))
	m.Write([]byte("."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Verify checks a webhook signature in constant time.
func Verify(secret []byte, timestampHeader, signatureHeader string, body []byte) bool {
	ts, err := strconv.ParseInt(timestampHeader, 10, 64)
	if err != nil || signatureHeader == "" {
		return false
	}
	want := Sign(secret, ts, body)
	return hmac.Equal([]byte(want), []byte(signatureHeader))
}

// WebhookEvent is the provider's webhook body.
type WebhookEvent struct {
	EventID   string            `json:"event_id"`
	MessageID string            `json:"message_id"`
	Type      string            `json:"type"` // delivered | bounced | complained
	Timestamp time.Time         `json:"timestamp"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}
