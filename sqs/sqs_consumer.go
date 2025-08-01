package sqs

import (
	"context"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"log"
	"strconv"
	"sync"
	"time"
)

type Handler = func(ctx context.Context, message types.Message) error

type ConsumerConfig struct {
	SupervisorCount int     // will fetch messages
	BatchSize       int     // the number of messages to be fetched by each supervisor, should always be smaller than WorkerCount
	BatchWaitTime   int     // max time to wait for each batch of messages
	HandlerTimeout  int     // timeout to apply to handler calls
	FailDelay       int     // delay when returning a message to queue
	Handler         Handler // function to call for each received message
	Queue           string  // queue name
}

type Consumer struct {
	supervisorCount     int
	batchSize           int
	batchWaitTime       int
	handlerTimeout      int
	failDelay           int
	handler             Handler
	queueUrl            string
	client              *sqs.Client
	ctx                 context.Context
	cancel              context.CancelFunc
	supervisorWaitGroup *sync.WaitGroup
}

type handlerResult struct {
	message types.Message
	err     error
}

func (c *Consumer) StartAllSupervisors() {
	for i := 0; i < c.supervisorCount; i++ {
		supervisorId := i
		go c.StartSupervisor(supervisorId)
	}
}

func (c *Consumer) StartSupervisor(supervisorId int) {
	ch := make(chan handlerResult, c.batchSize)
	successes := make([]handlerResult, c.batchSize)
	failures := make([]handlerResult, c.batchSize)
	successReceipts := make([]types.DeleteMessageBatchRequestEntry, c.batchSize)
	failReceipts := make([]types.ChangeMessageVisibilityBatchRequestEntry, c.batchSize)

	for {
		if isDone(c.ctx) {
			log.Printf("Stopping supervisor %v\n", supervisorId)
			c.supervisorWaitGroup.Done()
			return

		}

		batch, err := c.client.ReceiveMessage(c.ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            &c.queueUrl,
			MaxNumberOfMessages: int32(c.batchSize),
			WaitTimeSeconds:     int32(c.batchWaitTime),
		})

		if err != nil {
			log.Printf("Unexpected error while fetching messages for supervisor %v: %v\n", supervisorId, err)
			continue
		}

		workersWaitGroup := &sync.WaitGroup{}
		currentBatchSize := len(batch.Messages)

		if currentBatchSize == 0 {
			continue
		}

		workersWaitGroup.Add(currentBatchSize)
		for _, message := range batch.Messages {
			go c.processMessage(workersWaitGroup, ch, message)
		}
		workersWaitGroup.Wait()

		clear(successes)
		successes = successes[:0]
		clear(failures)
		failures = failures[:0]

		for len(ch) > 0 {
			result := <-ch
			if result.err != nil {
				failures = append(failures, result)
			} else {
				successes = append(successes, result)
			}
		}

		if len(successes) > 0 {
			clear(successReceipts)
			successReceipts = successReceipts[:0]

			for idx, success := range successes {
				id := strconv.Itoa(idx + 1)
				successReceipts = append(successReceipts, types.DeleteMessageBatchRequestEntry{
					ReceiptHandle: success.message.ReceiptHandle,
					Id:            &id,
				})
			}

			deleteResult, err := c.client.DeleteMessageBatch(c.ctx, &sqs.DeleteMessageBatchInput{
				QueueUrl: &c.queueUrl,
				Entries:  successReceipts,
			})
			if err != nil {
				log.Printf("Unexpected error while deleting messages for supervisor %v: %v\n", supervisorId, err)
			} else if len(deleteResult.Failed) > 0 {
				for failed := range deleteResult.Failed {
					log.Printf("Failed to delete message for supervisor %v: %+v\n", supervisorId, failed)
				}
			}
		}

		if len(failures) > 0 {
			clear(failReceipts)
			failReceipts = failReceipts[:0]

			for idx, failure := range failures {
				id := strconv.Itoa(idx + 1)
				failReceipts = append(failReceipts, types.ChangeMessageVisibilityBatchRequestEntry{
					Id:                &id,
					ReceiptHandle:     failure.message.ReceiptHandle,
					VisibilityTimeout: int32(c.failDelay),
				})
				log.Printf("Failure while running handler in supervisor %v: %v\n", supervisorId, failure.err)
			}

			changeVisibilityResult, err := c.client.ChangeMessageVisibilityBatch(c.ctx, &sqs.ChangeMessageVisibilityBatchInput{
				QueueUrl: &c.queueUrl,
				Entries:  failReceipts,
			})
			if err != nil {
				log.Printf("Unexpected error while changing visibility timeouts of messages for supervisor %v: %v\n", supervisorId, err)
			} else if len(changeVisibilityResult.Failed) > 0 {
				for failed := range changeVisibilityResult.Failed {
					log.Printf("Failed to change visibility timeout of message for supervisor %v: %+v\n", supervisorId, failed)
				}
			}
		}
	}
}

func (c *Consumer) processMessage(wg *sync.WaitGroup, result chan handlerResult, message types.Message) {
	withTimeout, cancel := context.WithTimeout(c.ctx, time.Duration(c.handlerTimeout)*time.Second)
	sent := false
	defer func() {
		err := recover()
		if err != nil {
			if !sent {
				result <- handlerResult{message, anyToError(err)}
				wg.Done()
			} else {
				log.Printf("Panicked while processing message, but result was already sent: %v\n", anyToError(err))
			}
		}
		cancel()
	}()

	err := c.handler(withTimeout, message)
	result <- handlerResult{message, err}
	wg.Done()
	sent = true
}

func anyToError(value any) error {
	switch v := value.(type) {
	case error:
		return v
	case string:
		return errors.New(v)
	default:
		return errors.New(fmt.Sprint(v))
	}
}

func isDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func InitConsumer(ctx context.Context, awsConfig *aws.Config, config *ConsumerConfig) *Consumer {
	if config.BatchSize > 10 {
		log.Panicln("BatchSize must be <= 10")
	}

	client := sqs.NewFromConfig(*awsConfig)
	url, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{
		QueueName: &config.Queue,
	})

	if err != nil {
		log.Panicf("Error getting queue URL: %v\n", err)
	}

	withCancel, cancel := context.WithCancel(ctx)
	wg := &sync.WaitGroup{}
	wg.Add(config.SupervisorCount)

	consumer := Consumer{
		supervisorCount:     config.SupervisorCount,
		batchSize:           config.BatchSize,
		handler:             config.Handler,
		queueUrl:            *url.QueueUrl,
		client:              client,
		ctx:                 withCancel,
		cancel:              cancel,
		supervisorWaitGroup: wg,
	}

	consumer.StartAllSupervisors()

	return &consumer
}

func (c *Consumer) Stop() {
	c.cancel()
	c.supervisorWaitGroup.Wait()
}
