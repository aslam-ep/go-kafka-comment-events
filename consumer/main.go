package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/IBM/sarama"
)

type ConsumerGroup struct {
	brokers []string
	topics  []string
	group   string
}

func NewConsumerGroup(brokers string, topics string, group string) *ConsumerGroup {
	if len(brokers) == 0 || len(topics) == 0 || len(group) == 0 {
		panic("no config: brokers or topics or group")
	}

	return &ConsumerGroup{
		brokers: strings.Split(brokers, ","),
		topics:  strings.Split(topics, ","),
		group:   group,
	}
}

func (c *ConsumerGroup) ConnectConsumer() (sarama.ConsumerGroup, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}

	client, err := sarama.NewConsumerGroup(c.brokers, c.group, config)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func main() {
	keepRunning := true
	log.Println("Starting the consumer...")

	brokerURL := os.Getenv("KAFKA_BROKER_URL")
	if brokerURL == "" {
		brokerURL = "broker:9092" // default for Docker
	}

	consumerGroup := NewConsumerGroup(brokerURL, "comments", "consumer-group-1")
	client, err := consumerGroup.ConnectConsumer()
	if err != nil {
		panic(err)
	}

	consumer := Consumer{
		ready: make(chan bool),
	}

	ctx, cancel := context.WithCancel(context.Background())

	wg := &sync.WaitGroup{}
	wg.Add(1)

	go func() {
		defer wg.Done()
		for {
			if err := client.Consume(ctx, consumerGroup.topics, &consumer); err != nil {
				if errors.Is(err, sarama.ErrClosedConsumerGroup) {
					return
				}
				log.Printf("Error from consumer: %v", err)
			}

			if ctx.Err() != nil {
				return 
			}
			consumer.ready = make(chan bool)
		}

	}()

	<-consumer.ready
	log.Println("Consumer up and running")

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	for keepRunning {
		select {
		case <-ctx.Done():
			log.Println("terminating: context cancelled")
			keepRunning = false
		case <-sigterm:
			log.Println("terminating: got kill signal")
		}
	}

	cancel()
	wg.Wait()
	if err = client.Close(); err != nil {
		log.Panicf("Error closing client: %v", err)
	}
}

// Consumer Group specifics
type Consumer struct {
	ready chan bool
}

func (consumer *Consumer) Setup(sarama.ConsumerGroupSession) error {
	// Mark the consumer as ready
	close(consumer.ready)
	return nil
}

func (consumer *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (consumer *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				log.Printf("message channel was closed")
				return nil
			}
			log.Printf("Message claimed: value = %s, timestamp = %v, topic = %s", string(message.Value), message.Timestamp, message.Topic)
		case <-session.Context().Done():
			return nil
		}
	}
}