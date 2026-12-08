package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

const Version = int32(1)
const prefix = "pubsub-"

type Kind string

const (
	Event Kind = "event"
)

type Message struct {
	ID, CorrelationID, Operation, ContentType string
	Kind                                      Kind
	Body                                      []byte
	Attempt                                   int32
	Redelivered                               bool
	Headers                                   amqp.Table
}

func (m Message) Validate() error {
	if m.ID == "" || m.Operation == "" {
		return fmt.Errorf("message ID and operation are required")
	}
	if strings.ContainsAny(m.Operation, "*#") {
		return fmt.Errorf("message operation must be an exact name")
	}
	if m.Kind != Event {
		return fmt.Errorf("invalid message kind %q", m.Kind)
	}
	if m.Attempt < 0 {
		return fmt.Errorf("negative attempt")
	}
	if !strings.HasPrefix(m.ContentType, "application/") {
		return fmt.Errorf("invalid content type")
	}
	return nil
}

func (m Message) Publishing() amqp.Publishing {
	h := make(amqp.Table, len(m.Headers)+6)
	for k, v := range m.Headers {
		h[k] = v
	}
	h[prefix+"version"] = Version
	h[prefix+"kind"] = string(m.Kind)
	h[prefix+"operation"] = m.Operation
	h[prefix+"attempt"] = m.Attempt
	return amqp.Publishing{MessageId: m.ID, CorrelationId: m.CorrelationID, ContentType: m.ContentType, Type: string(m.Kind), Body: m.Body, Headers: h, DeliveryMode: amqp.Persistent}
}

func Decode(d amqp.Delivery) (Message, error) {
	version, ok := d.Headers[prefix+"version"].(int32)
	if !ok || version != Version {
		return Message{}, fmt.Errorf("unsupported protocol version")
	}
	kind, _ := d.Headers[prefix+"kind"].(string)
	if d.Type != kind {
		return Message{}, fmt.Errorf("AMQP type differs from protocol kind")
	}
	op, _ := d.Headers[prefix+"operation"].(string)
	attempt, ok := d.Headers[prefix+"attempt"].(int32)
	if !ok {
		return Message{}, fmt.Errorf("invalid attempt")
	}
	m := Message{ID: d.MessageId, CorrelationID: d.CorrelationId, Operation: op, ContentType: d.ContentType, Kind: Kind(kind), Body: d.Body, Attempt: attempt, Headers: d.Headers}
	m.Redelivered = d.Redelivered
	return m, m.Validate()
}

func Queue(namespace, kind, identity string) string {
	sum := sha256.Sum256([]byte(identity))
	return namespace + ".pubsub.v1." + kind + "." + hex.EncodeToString(sum[:16])
}

// MatchTopic uses RabbitMQ's dot-separated * (one word) and # (zero or more).
func MatchTopic(pattern, key string) bool {
	p, k := strings.Split(pattern, "."), strings.Split(key, ".")
	previous := make([]bool, len(k)+1)
	previous[0] = true
	for _, part := range p {
		next := make([]bool, len(k)+1)
		if part == "#" {
			next[0] = previous[0]
		}
		for j := 1; j <= len(k); j++ {
			if part == "#" {
				next[j] = previous[j] || next[j-1]
			} else {
				next[j] = previous[j-1] && (part == "*" || part == k[j-1])
			}
		}
		previous = next
	}
	return previous[len(k)]
}

const (
	DeadReasonHeader       = "pubsub-dead-reason"
	DeadAtHeader           = "pubsub-dead-at"
	DeadSubscriptionHeader = "pubsub-dead-subscription"
	DeadCodeHeader         = "pubsub-dead-error-code"
)
