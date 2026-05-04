package kafka

import (
	"log"

	"github.com/IBM/sarama"
)

type Producer struct {
	AsyncProducer sarama.AsyncProducer
}

func NewProducer(brokers []string) (*Producer, error) {
	config := sarama.NewConfig()

	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	config.Producer.Idempotent = true
	config.Net.MaxOpenRequests = 1 

	producer, err := sarama.NewAsyncProducer(brokers, config)
	if err != nil {
		return nil, err
	}

	p := &Producer{AsyncProducer: producer}

	go p.handleErrors()
	go p.handleSuccess()

	return p, nil
}

func (p *Producer) handleErrors() {
	for err := range p.AsyncProducer.Errors() {
		log.Println("❌ Producer error:", err.Error())
	}
}

func (p *Producer) handleSuccess() {
	for msg := range p.AsyncProducer.Successes() {
		log.Printf("✅ Message sent: topic=%s partition=%d offset=%d",
			msg.Topic, msg.Partition, msg.Offset)
	}
}

func (p *Producer) Send(topic string, key string, value string) {
	message := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.StringEncoder(value),
	}

	p.AsyncProducer.Input() <- message
}

func (p *Producer) Close() {
	if err := p.AsyncProducer.Close(); err != nil {
		log.Println("Error closing producer:", err)
	}
}
