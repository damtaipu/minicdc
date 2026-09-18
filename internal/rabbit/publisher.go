package rabbit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dt2/mini-cdc/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	cfg      config.RabbitMQConfig
	mu       sync.Mutex
	conn     *amqp.Connection
	ch       *amqp.Channel
	confirms <-chan amqp.Confirmation
}

func New(cfg config.RabbitMQConfig) *Publisher { return &Publisher{cfg: cfg} }
func (p *Publisher) Connect() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.connectLocked()
}
func (p *Publisher) connectLocked() error {
	if p.conn != nil && !p.conn.IsClosed() && p.ch != nil {
		return nil
	}
	conn, err := amqp.Dial(p.cfg.URL)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return err
	}
	if err := ch.ExchangeDeclare(p.cfg.Exchange, p.cfg.ExchangeType, p.cfg.Durable, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}
	var confirms <-chan amqp.Confirmation
	if p.cfg.PublisherConfirm {
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return err
		}
		confirms = ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	}
	p.conn = conn
	p.ch = ch
	p.confirms = confirms
	return nil
}
func (p *Publisher) Publish(ctx context.Context, routingKey string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.connectLocked(); err != nil {
		return err
	}
	if p.cfg.PublisherConfirm {
		dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, p.cfg.Exchange, routingKey, false, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Timestamp: time.Now(), Body: body})
		if err != nil {
			p.resetLocked()
			return err
		}
		ok, err := dc.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("rabbitmq negatively acknowledged publication")
		}
		return nil
	}
	if err := p.ch.PublishWithContext(ctx, p.cfg.Exchange, routingKey, false, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Timestamp: time.Now(), Body: body}); err != nil {
		p.resetLocked()
		return err
	}
	return nil
}
func (p *Publisher) resetLocked() {
	if p.ch != nil {
		_ = p.ch.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.ch = nil
	p.conn = nil
	p.confirms = nil
}
func (p *Publisher) Close() { p.mu.Lock(); defer p.mu.Unlock(); p.resetLocked() }
