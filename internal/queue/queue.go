// Package queue wraps Google Cloud Pub/Sub. Messages only *wake up* work:
// every handler re-reads state from Postgres and is idempotent, so lost,
// duplicated, reordered or concurrent deliveries cannot change the outcome.
package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Topics. Each has one shared subscription (competing consumers): every
// worker instance pulls from the same subscription.
const (
	TopicExpand = "campaign-expand"
	TopicSend   = "campaign-send"
)

// Subscription returns the shared subscription id for a topic.
func Subscription(topic string) string { return topic + "-workers" }

// ExpandMsg asks a worker to expand a campaign's list into recipients.
type ExpandMsg struct {
	CampaignID string `json:"campaign_id"`
}

// SendMsg asks a worker to send one chunk of a campaign.
type SendMsg struct {
	CampaignID string `json:"campaign_id"`
	Chunk      int    `json:"chunk"`
}

// Handler processes one message. Returning an error nacks it (redelivery).
type Handler func(ctx context.Context, data []byte) error

// Bus publishes and receives messages.
type Bus struct {
	client *pubsub.Client
	log    *slog.Logger

	mu         sync.Mutex
	publishers map[string]*pubsub.Publisher

	// DuplicateRate (0..1) is a chaos knob: the fraction of deliveries that
	// are handed to the handler twice, concurrently, and of publishes that are
	// sent twice. Always 0 in production.
	DuplicateRate float64
}

// New connects to Pub/Sub (or the emulator when PUBSUB_EMULATOR_HOST is set)
// and makes sure topics and subscriptions exist.
func New(ctx context.Context, projectID string, log *slog.Logger) (*Bus, error) {
	c, err := pubsub.NewClient(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("pubsub client: %w", err)
	}
	b := &Bus{client: c, log: log, publishers: map[string]*pubsub.Publisher{}}
	if err := b.ensure(ctx); err != nil {
		_ = c.Close()
		return nil, err
	}
	return b, nil
}

// ensure creates topics and subscriptions if missing. Safe to run from any
// number of instances at once: AlreadyExists is success.
func (b *Bus) ensure(ctx context.Context) error {
	project := b.client.Project()
	for _, t := range []string{TopicExpand, TopicSend} {
		topicName := fmt.Sprintf("projects/%s/topics/%s", project, t)
		_, err := b.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("create topic %s: %w", t, err)
		}
		_, err = b.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:               fmt.Sprintf("projects/%s/subscriptions/%s", project, Subscription(t)),
			Topic:              topicName,
			AckDeadlineSeconds: 60,
			RetryPolicy: &pubsubpb.RetryPolicy{
				MinimumBackoff: durationpb.New(time.Second),
				MaximumBackoff: durationpb.New(30 * time.Second),
			},
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("create subscription %s: %w", t, err)
		}
	}
	return nil
}

func (b *Bus) publisher(topic string) *pubsub.Publisher {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.publishers[topic]
	if !ok {
		p = b.client.Publisher(topic)
		b.publishers[topic] = p
	}
	return p
}

// Publish sends data and waits for the server ack.
func (b *Bus) Publish(ctx context.Context, topic string, data []byte) error {
	times := 1
	if b.DuplicateRate > 0 && rand.Float64() < b.DuplicateRate {
		times = 2
	}
	for i := 0; i < times; i++ {
		res := b.publisher(topic).Publish(ctx, &pubsub.Message{Data: data})
		if _, err := res.Get(ctx); err != nil {
			return fmt.Errorf("publish %s: %w", topic, err)
		}
	}
	return nil
}

// Receive pulls from the topic's shared subscription until ctx ends,
// running up to concurrency handlers at once.
func (b *Bus) Receive(ctx context.Context, topic string, concurrency int, h Handler) error {
	sub := b.client.Subscriber(Subscription(topic))
	sub.ReceiveSettings.MaxOutstandingMessages = concurrency
	sub.ReceiveSettings.NumGoroutines = 1
	sub.ReceiveSettings.MaxExtension = 30 * time.Minute // long chunks keep their lease

	for {
		err := sub.Receive(ctx, func(mctx context.Context, m *pubsub.Message) {
			if b.DuplicateRate > 0 && rand.Float64() < b.DuplicateRate {
				// Chaos: process the same delivery concurrently a second time.
				go func() {
					if err := h(context.WithoutCancel(mctx), m.Data); err != nil {
						b.log.Warn("duplicate delivery handler failed", "topic", topic, "err", err)
					}
				}()
			}
			if err := h(mctx, m.Data); err != nil {
				b.log.Error("handler failed; nacking for redelivery", "topic", topic, "err", err)
				m.Nack()
				return
			}
			m.Ack()
		})
		if ctx.Err() != nil {
			return nil
		}
		// Receive returned on its own (e.g. emulator restarted). Recreate
		// resources and resume rather than dying.
		b.log.Error("receive stopped; restarting", "topic", topic, "err", err)
		time.Sleep(2 * time.Second)
		if eerr := b.ensure(ctx); eerr != nil && !errors.Is(eerr, context.Canceled) {
			b.log.Error("ensure topics failed", "err", eerr)
		}
	}
}

// Close flushes publishers and closes the client.
func (b *Bus) Close() {
	b.mu.Lock()
	for _, p := range b.publishers {
		p.Stop()
	}
	b.mu.Unlock()
	_ = b.client.Close()
}
