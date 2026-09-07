package worker

import (
	"context"
	"errors"
	"goqueue/internal/queue"
	"time"
)

func Run(q *queue.MemoryQueue, c context.Context) error {
	for {
		if c.Err() != nil {
			return nil
		}
		jobData, err := q.Claim()
		if err != nil {
			if errors.Is(err, queue.NoJobToClaimErr) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}

		//Do something with job data

		if jobData.Type == "fail" {
			q.Fail(jobData.ID)
		} else {
			q.Complete(jobData.ID)
		}
	}
}

func RunRequeueStuck(q *queue.MemoryQueue, d time.Duration, c context.Context) {
	for {
		if c.Err() != nil {
			return
		}
		q.RequeueStuck(d)
		time.Sleep(100 * time.Millisecond)
		continue
	}
}
func RunRequeueFailed(q *queue.MemoryQueue, c context.Context) {
	for {
		if c.Err() != nil {
			return
		}
		q.RequeueFailed()
		time.Sleep(100 * time.Millisecond)
		continue
	}
}

func StartPool(queue *queue.MemoryQueue, n int, c context.Context) {
	for range n {
		go Run(queue, c)
	}
}

func StartRequeue(queue *queue.MemoryQueue, d time.Duration, c context.Context) {
	go RunRequeueStuck(queue, d, c)
	go RunRequeueFailed(queue, c)
}
