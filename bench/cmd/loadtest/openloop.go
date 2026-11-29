package main

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"time"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

type openLoopResult struct {
	Offered, Completed, Dropped, Failed int
	P50, P99                            time.Duration
}

// runOpenLoop schedules arrivals against the original clock. When all
// workers are busy and the queue is full, it records dropped arrivals.
func runOpenLoop(clients []pb.NuclaDBClient, base, queries [][]float32, rate, workers, topK, ef, buckets int, churn float64, duration time.Duration) openLoopResult {
	type job struct {
		at time.Time
		id int
	}
	type sample struct {
		latency time.Duration
		err     error
	}
	queue := make(chan job, workers)
	samples := make(chan sample, workers)
	var workersDone sync.WaitGroup
	for i := range workers {
		workersDone.Go(func() {
			client := clients[i%len(clients)]
			for j := range queue {
				rng := rand.New(rand.NewSource(int64(j.id)))
				query := queries[rng.Intn(len(queries))]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				var err error
				if rng.Float64() < churn {
					id := "churn-" + strconv.Itoa(rng.Intn(workers))
					_, err = client.Delete(ctx, &pb.DeleteRequest{Id: id})
					if err == nil {
						_, err = client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{
							Id: id, Values: base[rng.Intn(len(base))], Metadata: bucketMetadata(j.id, buckets),
						}})
					}
				} else {
					req := &pb.SearchRequest{Query: query, TopK: int32(topK), EfSearch: int32(ef)}
					if buckets > 0 {
						req.Filters = []*pb.MetadataFilter{{Key: "bucket", Value: strconv.Itoa(rng.Intn(buckets))}}
					}
					_, err = client.Search(ctx, req)
				}
				cancel()
				samples <- sample{time.Since(j.at), err}
			}
		})
	}
	var result openLoopResult
	var latencies []time.Duration
	done := make(chan struct{})
	go func() {
		defer close(done)
		for s := range samples {
			if s.err != nil {
				result.Failed++
				continue
			}
			latencies = append(latencies, s.latency)
		}
	}()
	start := time.Now()
	offered := int(duration.Seconds() * float64(rate))
	dropped := 0
	for i := range offered {
		at := start.Add(time.Duration(float64(i) / float64(rate) * float64(time.Second)))
		time.Sleep(time.Until(at))
		select {
		case queue <- job{at, i}:
		default:
			dropped++
		}
	}
	close(queue)
	workersDone.Wait()
	close(samples)
	<-done
	result.Offered, result.Dropped, result.Completed = offered, dropped, len(latencies)
	result.P50, result.P99 = pct(latencies, .5), pct(latencies, .99)
	return result
}

func bucketMetadata(id, buckets int) map[string]string {
	if buckets <= 0 {
		return nil
	}
	return map[string]string{"bucket": strconv.Itoa(id % buckets)}
}

func seedBuckets(client pb.NuclaDBClient, base [][]float32, buckets int) error {
	const batchSize = 256
	for start := 0; start < len(base); start += batchSize {
		vectors := make([]*pb.Vector, 0, batchSize)
		for id := start; id < min(len(base), start+batchSize); id++ {
			vectors = append(vectors, &pb.Vector{
				Id: strconv.Itoa(id), Values: base[id], Metadata: bucketMetadata(id, buckets),
			})
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		_, err := client.BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: vectors})
		cancel()
		if err != nil {
			return fmt.Errorf("seed filter buckets: %w", err)
		}
	}
	return nil
}
