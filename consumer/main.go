package main

import "consumer/kafka"

func main() {
	brokers := []string{"localhost:9092"}
	groupID := "demo-group"
	topics := []string{"demo-topic"}

	kafka.StartConsumer(brokers, groupID, topics)
}
