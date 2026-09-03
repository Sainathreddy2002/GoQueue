package worker

import (
	"errors"
	"goqueue/internal/queue"
	"time"
)

func Run(q *queue.MemoryQueue) error {
	for {
		jobData, err := q.Claim()
		if err != nil {
			if errors.Is(err, queue.NoJobToClaimErr) {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			return err
		}

		//Do something with job data

		q.Complete(jobData.ID)
		// return nil
	}
}

func StartPool(queue *queue.MemoryQueue, n int) {
	for range n {
		go Run(queue)
	}
}
