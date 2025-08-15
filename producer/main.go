package main

import (
    "encoding/json"
    "log"
    "os"

    "github.com/IBM/sarama"
    "github.com/gofiber/fiber/v2"
)

type Comment struct {
    Text string `json:"text"`
}

func main() {
    app := fiber.New()
    api := app.Group("/api/v1")
    api.Post("/comments", createCommentHandler)
    log.Fatal(app.Listen(":3000"))
}

func getBrokerURLs() []string {
    brokerURL := os.Getenv("KAFKA_BROKER_URL")
    if brokerURL == "" {
        brokerURL = "broker:9092"
    }
    return []string{brokerURL}
}

func newSyncProducer(brokers []string) (sarama.SyncProducer, error) {
    config := sarama.NewConfig()
    config.Producer.Return.Successes = true
    config.Producer.RequiredAcks = sarama.WaitForAll
    config.Producer.Retry.Max = 5
    return sarama.NewSyncProducer(brokers, config)
}

func pushCommentToKafka(topic string, message []byte) error {
    producer, err := newSyncProducer(getBrokerURLs())
    if err != nil {
        return err
    }
    defer producer.Close()

    msg := &sarama.ProducerMessage{
        Topic: topic,
        Value: sarama.ByteEncoder(message),
    }

    partition, offset, err := producer.SendMessage(msg)
    if err != nil {
        return err
    }

    log.Printf("Message stored in topic(%s)/partition(%d)/offset(%d)", topic, partition, offset)
    return nil
}

func createCommentHandler(c *fiber.Ctx) error {
    var cmt Comment
    if err := c.BodyParser(&cmt); err != nil {
        log.Println("Body parse error:", err)
        return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
            "success": false,
            "message": "Invalid request body",
        })
    }

    cmtBytes, err := json.Marshal(&cmt)
    if err != nil {
        log.Println("JSON marshal error:", err)
        return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
            "success": false,
            "message": "Error processing comment",
        })
    }

    if err := pushCommentToKafka("comments", cmtBytes); err != nil {
        log.Println("Kafka push error:", err)
        return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
            "success": false,
            "message": "Failed to push comment to Kafka",
        })
    }

    return c.JSON(fiber.Map{
        "success": true,
        "message": "Comment pushed successfully",
        "comment": cmt,
	})
}