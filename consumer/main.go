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

type ConsumerGroupConfig struct {
    Brokers []string
    Topics  []string
    Group   string
}

func NewConsumerGroupConfig(brokers, topics, group string) *ConsumerGroupConfig {
    if brokers == "" || topics == "" || group == "" {
        log.Fatal("Missing config: brokers, topics, or group")
    }
    return &ConsumerGroupConfig{
        Brokers: strings.Split(brokers, ","),
        Topics:  strings.Split(topics, ","),
        Group:   group,
    }
}

func (c *ConsumerGroupConfig) NewSaramaConsumerGroup() (sarama.ConsumerGroup, error) {
    config := sarama.NewConfig()
    config.Consumer.Return.Errors = true
    config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
    return sarama.NewConsumerGroup(c.Brokers, c.Group, config)
}

type Consumer struct {
    ready chan struct{}
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
    close(c.ready)
    return nil
}

func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
    return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for {
        select {
        case message, ok := <-claim.Messages():
            if !ok {
                return nil
            }
            log.Printf("Message claimed: value=%s, timestamp=%v, topic=%s", string(message.Value), message.Timestamp, message.Topic)
            session.MarkMessage(message, "")
        case <-session.Context().Done():
            return nil
        }
    }
}

func main() {
    log.Println("Starting the consumer...")

    brokerURL := os.Getenv("KAFKA_BROKER_URL")
    if brokerURL == "" {
        brokerURL = "broker:9092"
    }

    cfg := NewConsumerGroupConfig(brokerURL, "comments", "consumer-group-1")
    client, err := cfg.NewSaramaConsumerGroup()
    if err != nil {
        log.Fatalf("Failed to create consumer group: %v", err)
    }
    defer func() {
        if err := client.Close(); err != nil {
            log.Printf("Error closing client: %v", err)
        }
    }()

    consumer := &Consumer{ready: make(chan struct{})}
    ctx, cancel := context.WithCancel(context.Background())
    wg := &sync.WaitGroup{}
    wg.Add(1)

    go func() {
        defer wg.Done()
        for {
            if err := client.Consume(ctx, cfg.Topics, consumer); err != nil && !errors.Is(err, sarama.ErrClosedConsumerGroup) {
                log.Printf("Error from consumer: %v", err)
            }
            if ctx.Err() != nil {
                return
            }
            consumer.ready = make(chan struct{})
        }
    }()

    <-consumer.ready
    log.Println("Consumer up and running")

    sigterm := make(chan os.Signal, 1)
    signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

    select {
    case <-sigterm:
        log.Println("Terminating: received signal")
    case <-ctx.Done():
        log.Println("Terminating: context cancelled")
    }

    cancel()
    wg.Wait()
}