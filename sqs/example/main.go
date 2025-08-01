package main

import (
	"context"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strawman/common"
	sqs2 "strawman/sqs"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func setenv(key, value string) {
	err := os.Setenv(key, value)
	if err != nil {
		log.Panicf("Could not set %v env var: %v", key, err)
	}
}

func testHandler(ctx context.Context, message types.Message) error {
	log.Printf("Received message %v: %v", *message.MessageId, *message.Body)
	time.Sleep(1 * time.Second)

	num := rand.Float64()
	if num < 0.05 {
		return errors.New("TestHandler failed: " + *message.MessageId)
	} else if num >= 0.95 {
		panic("TestHandler panicked: " + *message.MessageId)
	}

	log.Printf("Processed message: %v", *message.MessageId)
	return nil
}

func spamMessages(awsConfig *aws.Config, queue string, done chan struct{}) {
	ctx := context.TODO()
	client := sqs.NewFromConfig(*awsConfig)
	url, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{
		QueueName: &queue,
	})
	if err != nil {
		log.Panicf("Error getting queue URL: %v\n", err)
	}

	raw, err := os.ReadFile("/usr/share/dict/words")
	if err != nil {
		log.Panicf("Error loading file: %v\n", err)
	}

	words := strings.Split(string(raw), "\n")
	sample := func() string {
		builder := strings.Builder{}
		for _ = range 10 {
			idx := rand.Intn(len(words))
			builder.WriteString(words[idx])
			builder.WriteString(" ")
		}
		return builder.String()
	}

	messages := make([]types.SendMessageBatchRequestEntry, 10)

	for {
		select {
		case <-done:
			return
		default:
			{
				for i := range 10 {
					id := strconv.Itoa(i)
					body := sample()
					messages[i] = types.SendMessageBatchRequestEntry{
						Id:           &id,
						MessageBody:  &body,
						DelaySeconds: 3,
					}
				}
				_, err := client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
					QueueUrl: url.QueueUrl,
					Entries:  messages,
				})
				if err != nil {
					log.Panicf("Error sending message batch: %v\n", err)
				}
				time.Sleep(time.Duration(200+rand.Intn(300)) * time.Millisecond)
			}
		}
	}
}

func main() {
	setenv("AWS_BASE_ENDPOINT", "http://localhost:4566")
	setenv("AWS_ACCESS_KEY_ID", "X")
	setenv("AWS_SECRET_ACCESS_KEY", "X")

	ctx := context.Background()
	overrides := common.InitOverrides()
	awsConfig := common.InitConfig(ctx, &overrides)
	done := make(chan struct{}, 1)
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	log.Println("Waiting for signal to finish")

	consumer := sqs2.InitConsumer(ctx, &awsConfig, &sqs2.ConsumerConfig{
		SupervisorCount: 1,
		BatchSize:       10,
		BatchWaitTime:   10,
		HandlerTimeout:  3,
		FailDelay:       3,
		Handler:         testHandler,
		Queue:           "test-queue",
	})

	go spamMessages(&awsConfig, "test-queue", done)

	select {
	case s := <-sigs:
		{
			log.Printf("Caught %v, stopping consumer\n", s)
			done <- struct{}{}
			consumer.Stop()
		}
	}
}
