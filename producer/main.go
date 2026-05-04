package main

import (
	"bufio"
	"fmt"
	"os"
	"producer/kafka"
)

func main() {
	brokers := []string{"127.0.0.1:9092"}

	p, err := kafka.NewProducer(brokers)
	if err != nil {
		panic(err)
	}
	defer p.Close()

	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("🚀 Kafka Producer Started")
	fmt.Println("Type a message and press ENTER to send. Type 'exit' to quit.")
	fmt.Println("----------------------------------------------------------")

	for {
		fmt.Print("> ")

		if !scanner.Scan() {
			continue // wait until real input arrives
		}

		msg := scanner.Text()

		if msg == "" {
			continue
		}

		if msg == "exit" {
			fmt.Println("👋 Exiting producer...")
			break
		}

		p.Send("demo-topic", "cli-user", msg)
		fmt.Println("✔ Message sent!")
	}
}
