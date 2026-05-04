package kafka

import (
	"context"
	"log"

	"github.com/IBM/sarama"
)

type ConsumerGroupHandler struct{}

func (ConsumerGroupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (ConsumerGroupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// Actual message consumption logic
func (ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		log.Printf("📩 Received message: topic=%s partition=%d value=%s",
			msg.Topic, msg.Partition, string(msg.Value))

		session.MarkMessage(msg, "")
	}
	return nil
}

func StartConsumer(brokers []string, groupID string, topics []string) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	consumerGroup, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		log.Fatal("Error creating consumer:", err)
	}

	log.Println("🚀 Sarama Consumer started...")

	handler := ConsumerGroupHandler{}
	ctx := context.Background()

	for {
		err := consumerGroup.Consume(ctx, topics, handler)
		if err != nil {
			log.Println("Error during consumption:", err)
		}
	}
}
