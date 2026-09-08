package worker

import (
	"context"
	"errors"
	"goqueue/internal/queue"
	"time"
)

func Run(q *queue.PostgresQueue, queueName string, c context.Context) error {
	for {
		if c.Err() != nil {
			return nil
		}
		jobData, err := q.Claim(queueName)
		if err != nil {
			if errors.Is(err, queue.NoJobToClaimErr) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}

		//Do something with job data

		if jobData.Type == "fail" {
			q.FailJob(jobData.ID)
		} else {
			q.CompleteJob(jobData.ID)
		}
	}
}

func RunRequeueStuck(q *queue.PostgresQueue, d time.Duration, c context.Context) {
	for {
		if c.Err() != nil {
			return
		}
		q.Requeue(d)
		time.Sleep(100 * time.Millisecond)
		continue
	}
}
func RunRequeueFailed(q *queue.PostgresQueue, c context.Context) {
	for {
		if c.Err() != nil {
			return
		}
		q.RequeueFailed()
		time.Sleep(100 * time.Millisecond)
		continue
	}
}

func StartPool(queue *queue.PostgresQueue, n int, c context.Context) {
	for range n {
		go Run(queue, "default", c)
		go Run(queue, "email", c)
		go Run(queue, "something", c)
	}
}

func StartRequeue(queue *queue.PostgresQueue, d time.Duration, c context.Context) {
	go RunRequeueStuck(queue, d, c)
	go RunRequeueFailed(queue, c)
}
