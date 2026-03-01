// Copyright 2023 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package storer_test

import (
	"context"
	crand "crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"

	postagetesting "github.com/ethersphere/bee/v2/pkg/postage/testing"
	chunk "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/chunkstamp"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/reserve"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/stampindex"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/transaction"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/google/go-cmp/cmp"
)

func TestReserveSampler(t *testing.T) {
	const chunkCountPerPO = 10
	const maxPO = 10

	randChunks := func(baseAddr swarm.Address, timeVar uint64) []swarm.Chunk {
		var chs []swarm.Chunk
		for po := range maxPO {
			for range chunkCountPerPO {
				ch := chunk.GenerateValidRandomChunkAt(t, baseAddr, po).WithBatch(3, 2, false)
				if rand.Intn(2) == 0 { // 50% chance to wrap CAC into SOC
					ch = chunk.GenerateTestRandomSoChunk(t, ch)
				}

				// override stamp timestamp to be before the consensus timestamp
				ch = ch.WithStamp(postagetesting.MustNewStampWithTimestamp(timeVar))
				chs = append(chs, ch)
			}
		}
		return chs
	}

	testF := func(t *testing.T, baseAddr swarm.Address, st *storer.DB) {
		t.Helper()

		timeVar := uint64(time.Now().UnixNano())
		chs := randChunks(baseAddr, timeVar-1)

		putter := st.ReservePutter()
		for _, ch := range chs {
			err := putter.Put(context.Background(), ch)
			if err != nil {
				t.Fatal(err)
			}
		}

		t.Run("reserve size", reserveSizeTest(st.Reserve(), chunkCountPerPO*maxPO))

		var sample1 storer.Sample

		var (
			radius uint8 = 5
			anchor       = swarm.RandAddressAt(t, baseAddr, int(radius)).Bytes()
		)

		t.Run("reserve sample 1", func(t *testing.T) {
			sample, err := st.ReserveSample(context.TODO(), anchor, radius, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			assertValidSample(t, sample, radius, anchor)
			assertSampleNoErrors(t, sample)

			if sample.Stats.NewIgnored != 0 {
				t.Fatalf("sample should not have ignored chunks")
			}

			sample1 = sample
		})

		// We generate another 100 chunks. With these new chunks in the reserve, statistically
		// some of them should definitely make it to the sample based on lex ordering.
		chs = randChunks(baseAddr, timeVar+1)
		putter = st.ReservePutter()
		for _, ch := range chs {
			err := putter.Put(context.Background(), ch)
			if err != nil {
				t.Fatal(err)
			}
		}

		time.Sleep(time.Second)

		t.Run("reserve size", reserveSizeTest(st.Reserve(), 2*chunkCountPerPO*maxPO))

		// Now we generate another sample with the older timestamp. This should give us
		// the exact same sample, ensuring that none of the later chunks were considered.
		t.Run("reserve sample 2", func(t *testing.T) {
			sample, err := st.ReserveSample(context.TODO(), anchor, 5, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			if diff := cmp.Diff(sample.Items, sample1.Items, cmp.AllowUnexported(postage.Stamp{})); diff != "" {
				t.Fatalf("samples different (-want +have):\n%s", diff)
			}

			if sample.Stats.NewIgnored == 0 {
				t.Fatalf("sample should have some ignored chunks")
			}

			assertSampleNoErrors(t, sample)
		})

	}

	t.Run("disk", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }

		storer, err := diskStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
	t.Run("mem", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }

		storer, err := memStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
}

func TestReserveSamplerByShard(t *testing.T) {
	const chunkCountPerPO = 10
	const maxPO = 10

	randChunks := func(baseAddr swarm.Address, timeVar uint64) []swarm.Chunk {
		var chs []swarm.Chunk
		for po := range maxPO {
			for range chunkCountPerPO {
				ch := chunk.GenerateValidRandomChunkAt(t, baseAddr, po).WithBatch(3, 2, false)
				if rand.Intn(2) == 0 { // 50% chance to wrap CAC into SOC
					ch = chunk.GenerateTestRandomSoChunk(t, ch)
				}

				// override stamp timestamp to be before the consensus timestamp
				ch = ch.WithStamp(postagetesting.MustNewStampWithTimestamp(timeVar))
				chs = append(chs, ch)
			}
		}
		return chs
	}

	testF := func(t *testing.T, baseAddr swarm.Address, st *storer.DB) {
		t.Helper()

		timeVar := uint64(time.Now().UnixNano())
		chs := randChunks(baseAddr, timeVar-1)

		putter := st.ReservePutter()
		for _, ch := range chs {
			err := putter.Put(context.Background(), ch)
			if err != nil {
				t.Fatal(err)
			}
		}

		t.Run("reserve size", reserveSizeTest(st.Reserve(), chunkCountPerPO*maxPO))

		var (
			radius uint8 = 5
			anchor       = swarm.RandAddressAt(t, baseAddr, int(radius)).Bytes()
		)

		t.Run("identical to ReserveSample", func(t *testing.T) {
			sample1, err := st.ReserveSample(context.TODO(), anchor, radius, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			sample2, err := st.ReserveSampleByShard(context.TODO(), anchor, radius, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			if diff := cmp.Diff(sample1.Items, sample2.Items, cmp.AllowUnexported(postage.Stamp{})); diff != "" {
				t.Fatalf("ReserveSampleByShard differs from ReserveSample (-want +have):\n%s", diff)
			}

			assertValidSample(t, sample2, radius, anchor)
			assertSampleNoErrors(t, sample2)
		})
	}

	t.Run("disk", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }

		storer, err := diskStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
	t.Run("mem", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }

		storer, err := memStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
}

func TestReserveSamplerSisterNeighborhood(t *testing.T) {
	t.Parallel()

	const (
		chunkCountPerPO             = 64
		maxPO                       = 6
		committedDepth        uint8 = 5
		doubling              uint8 = 2
		depthOfResponsibility uint8 = committedDepth - doubling
	)

	randChunks := func(baseAddr swarm.Address, startingRadius int, timeVar uint64) []swarm.Chunk {
		var chs []swarm.Chunk
		for po := startingRadius; po < maxPO; po++ {
			for range chunkCountPerPO {
				ch := chunk.GenerateValidRandomChunkAt(t, baseAddr, po).WithBatch(3, 2, false)
				if rand.Intn(2) == 0 { // 50% chance to wrap CAC into SOC
					ch = chunk.GenerateTestRandomSoChunk(t, ch)
				}

				// override stamp timestamp to be before the consensus timestamp
				ch = ch.WithStamp(postagetesting.MustNewStampWithTimestamp(timeVar))
				chs = append(chs, ch)
			}
		}
		return chs
	}

	testF := func(t *testing.T, baseAddr swarm.Address, st *storer.DB) {
		t.Helper()

		count := 0
		// local neighborhood
		timeVar := uint64(time.Now().UnixNano())
		chs := randChunks(baseAddr, int(committedDepth), timeVar)
		putter := st.ReservePutter()
		for _, ch := range chs {
			err := putter.Put(context.Background(), ch)
			if err != nil {
				t.Fatal(err)
			}
		}
		count += len(chs)

		sisterAnchor := swarm.RandAddressAt(t, baseAddr, int(depthOfResponsibility))

		// chunks belonging to the sister neighborhood
		chs = randChunks(sisterAnchor, int(committedDepth), timeVar)
		putter = st.ReservePutter()
		for _, ch := range chs {
			err := putter.Put(context.Background(), ch)
			if err != nil {
				t.Fatal(err)
			}
		}
		count += len(chs)

		t.Run("reserve size", reserveSizeTest(st.Reserve(), count))

		t.Run("reserve sample", func(t *testing.T) {
			sample, err := st.ReserveSample(context.TODO(), sisterAnchor.Bytes(), doubling, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			assertValidSample(t, sample, doubling, baseAddr.Bytes())
			assertSampleNoErrors(t, sample)

			if sample.Stats.NewIgnored != 0 {
				t.Fatalf("sample should not have ignored chunks")
			}
		})

		t.Run("reserve sample 2", func(t *testing.T) {
			sample, err := st.ReserveSample(context.TODO(), sisterAnchor.Bytes(), committedDepth, timeVar, nil)
			if err != nil {
				t.Fatal(err)
			}

			assertValidSample(t, sample, depthOfResponsibility, baseAddr.Bytes())
			assertSampleNoErrors(t, sample)

			for _, s := range sample.Items {
				if got := swarm.Proximity(s.ChunkAddress.Bytes(), baseAddr.Bytes()); got != depthOfResponsibility {
					t.Fatalf("proximity must be exactly %d, got %d", depthOfResponsibility, got)
				}
			}

			if sample.Stats.NewIgnored != 0 {
				t.Fatalf("sample should not have ignored chunks")
			}
		})

	}

	t.Run("disk", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }
		opts.ReserveCapacityDoubling = 2

		storer, err := diskStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
	t.Run("mem", func(t *testing.T) {
		t.Parallel()
		baseAddr := swarm.RandAddress(t)
		opts := dbTestOps(baseAddr, 1000, nil, nil, time.Second)
		opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }
		opts.ReserveCapacityDoubling = 2

		storer, err := memStorer(t, opts)()
		if err != nil {
			t.Fatal(err)
		}
		testF(t, baseAddr, storer)
	})
}

func TestRandSample(t *testing.T) {
	t.Parallel()

	sample := storer.RandSample(t, nil)
	assertValidSample(t, sample, 0, nil)
}

func assertValidSample(t *testing.T, sample storer.Sample, minRadius uint8, anchor []byte) {
	t.Helper()

	// Assert that sample size is exactly storer.SampleSize
	if len(sample.Items) != storer.SampleSize {
		t.Fatalf("incorrect no of sample items, exp %d found %d", storer.SampleSize, len(sample.Items))
	}

	// Assert that sample item has all fields set
	assertSampleItem := func(item storer.SampleItem, i int) {
		if !item.TransformedAddress.IsValidNonEmpty() {
			t.Fatalf("sample item [%d]: transformed address should be set", i)
		}
		if !item.ChunkAddress.IsValidNonEmpty() {
			t.Fatalf("sample item [%d]: chunk address should be set", i)
		}
		if item.ChunkData == nil {
			t.Fatalf("sample item [%d]: chunk data should be set", i)
		}
		if item.Stamp == nil {
			t.Fatalf("sample item [%d]: stamp should be set", i)
		}
		if got := swarm.Proximity(item.ChunkAddress.Bytes(), anchor); got < minRadius {
			t.Fatalf("sample item [%d]: chunk should have proximity %d with the anchor, got %d", i, minRadius, got)
		}
	}
	for i, item := range sample.Items {
		assertSampleItem(item, i)
	}

	// Assert that transformed addresses are in ascending order
	for i := 0; i < len(sample.Items)-1; i++ {
		if sample.Items[i].TransformedAddress.Compare(sample.Items[i+1].TransformedAddress) != -1 {
			t.Fatalf("incorrect order of samples")
		}
	}
}

// benchDataMeta holds parameters that must be consistent between data
// generation and benchmarking.
type benchDataMeta struct {
	BaseAddr   string `json:"base_addr"`
	TimeVar    uint64 `json:"time_var"`
	TotalChunks int   `json:"total_chunks"`
}

func benchDataDir() string {
	if d := os.Getenv("BENCH_DATA_DIR"); d != "" {
		return d
	}
	return "/home/mac/benchdata"
}

func benchMetaPath() string { return filepath.Join(benchDataDir(), "meta.json") }
func benchStorePath() string { return filepath.Join(benchDataDir(), "store") }

// TestGenerateBenchData generates ~60 GB of chunk data for the reserve sample
// benchmark. Run this once with full machine resources:
//
//	BENCH_DATA_DIR=/home/mac/benchdata \
//	  go test ./pkg/storer/ -run TestGenerateBenchData -v -timeout 0
//
// The data persists across runs. Delete BENCH_DATA_DIR to regenerate.
// generateBatchIDs creates n random 32-byte batch IDs.
func generateBatchIDs(n int) [][]byte {
	ids := make([][]byte, n)
	for i := range ids {
		ids[i] = make([]byte, 32)
		_, _ = crand.Read(ids[i])
	}
	return ids
}

// insertChunks inserts totalChunks chunks into the reserve using parallel
// bulk transactions. Each worker processes batches of chunks, writing
// sharky data and all reserve index entries in one LevelDB commit per batch.
// This is dramatically faster than the reserve.Put() one-at-a-time path.
// Returns the number actually inserted.
func insertChunks(t *testing.T, st *storer.DB, batchIDs [][]byte, totalChunks int, timeVar uint64) int64 {
	t.Helper()

	const (
		txBatchSize = 100 // chunks per LevelDB transaction
		numWorkers  = 32  // parallel workers (matches sharky shard count)
	)

	ctx := context.Background()
	stor := st.Storage()
	baseAddr := st.BaseAddr()

	// Pre-allocate binID ranges for each worker to avoid contention.
	// Load current max binIDs, then assign non-overlapping ranges.
	baseBinIDs := make([]uint64, 256)
	for bin := range 256 {
		item := &reserve.BinItem{Bin: uint8(bin)}
		if err := stor.IndexStore().Get(item); err == nil {
			baseBinIDs[bin] = item.BinID
		}
	}
	// Each worker gets a generous ID range. With totalChunks spread ~uniformly
	// across 256 bins, each bin gets ~totalChunks/256 entries. Divide by workers.
	rangePerWorker := uint64(totalChunks/256/numWorkers) + 1000

	var inserted atomic.Int64

	// Distribute work across workers.
	perWorker := totalChunks / numWorkers
	remainder := totalChunks % numWorkers

	// Progress logger.
	insertStart := time.Now()
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				n := inserted.Load()
				rate := float64(n) / time.Since(insertStart).Seconds()
				t.Logf("  %d / %d chunks (%.0f/sec, %.1f GB, %v elapsed)",
					n, totalChunks, rate,
					float64(n)*4096/float64(1<<30),
					time.Since(insertStart).Round(time.Second))
			}
		}
	}()

	var wg sync.WaitGroup
	for w := range numWorkers {
		n := perWorker
		if w < remainder {
			n++
		}
		startIdx := w*perWorker + min(w, remainder)

		// Each worker gets its own binID offset range.
		workerBinBase := make([]uint64, 256)
		for bin := range 256 {
			workerBinBase[bin] = baseBinIDs[bin] + uint64(w)*rangePerWorker
		}

		wg.Add(1)
		go func(workerID, startIdx, n int, binIDs []uint64) {
			defer wg.Done()

			data := make([]byte, swarm.ChunkSize)

			for batchStart := 0; batchStart < n; batchStart += txBatchSize {
				batchEnd := min(batchStart+txBatchSize, n)

				// Generate chunks for this batch.
				chunks := make([]swarm.Chunk, 0, batchEnd-batchStart)
				for i := batchStart; i < batchEnd; i++ {
					globalIdx := startIdx + i
					_, _ = crand.Read(data)
					ch, err := cac.New(data)
					if err != nil {
						continue
					}
					batchID := batchIDs[globalIdx%len(batchIDs)]
					ch = ch.WithBatch(3, 2, false)
					ch = ch.WithStamp(postagetesting.MustNewFields(batchID, uint64(globalIdx), timeVar))
					chunks = append(chunks, ch)
				}

				// Write all chunks in one transaction.
				err := stor.Run(ctx, func(s transaction.Store) error {
					for _, ch := range chunks {
						// Write chunk data to sharky + RetrievalIndexItem.
						if err := s.ChunkStore().Put(ctx, ch); err != nil {
							return err
						}

						bin := swarm.Proximity(baseAddr.Bytes(), ch.Address().Bytes())
						binIDs[bin]++
						binID := binIDs[bin]

						stampHash, err := ch.Stamp().Hash()
						if err != nil {
							return err
						}
						chunkType := storage.ChunkType(ch)

						// Reserve index entries.
						if err := stampindex.Store(s.IndexStore(), "reserve", ch); err != nil {
							return err
						}
						if err := chunkstamp.Store(s.IndexStore(), "reserve", ch); err != nil {
							return err
						}
						if err := s.IndexStore().Put(&reserve.BatchRadiusItem{
							Bin:       bin,
							BinID:     binID,
							Address:   ch.Address(),
							BatchID:   ch.Stamp().BatchID(),
							StampHash: stampHash,
						}); err != nil {
							return err
						}
						if err := s.IndexStore().Put(&reserve.ChunkBinItem{
							Bin:       bin,
							BinID:     binID,
							Address:   ch.Address(),
							BatchID:   ch.Stamp().BatchID(),
							ChunkType: chunkType,
							StampHash: stampHash,
						}); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					t.Errorf("worker %d: bulk insert batch starting at %d: %v", workerID, batchStart, err)
					return
				}
				inserted.Add(int64(len(chunks)))
			}
		}(w, startIdx, n, workerBinBase)
	}
	wg.Wait()
	close(done)

	total := inserted.Load()

	// Write the final binID counters in a single transaction.
	// Collect the max binID across all workers for each bin.
	// Each worker's range is baseBinIDs[bin] + w*rangePerWorker, so the max
	// possible is baseBinIDs[bin] + numWorkers*rangePerWorker. We scan the
	// index to find actual maxima.
	err := stor.Run(ctx, func(s transaction.Store) error {
		// For each bin, the maximum binID used is the max across all workers.
		// Worker w used IDs starting at baseBinIDs[bin] + w*rangePerWorker + 1.
		// We can compute this without scanning.
		for bin := range 256 {
			maxBinID := baseBinIDs[bin]
			for w := range numWorkers {
				// Worker w's bin counter started at baseBinIDs[bin] + w*rangePerWorker.
				// Hard to know exactly how many it incremented without tracking, so
				// set to the max possible (the end of its range).
				candidate := baseBinIDs[bin] + uint64(w+1)*rangePerWorker
				if candidate > maxBinID {
					maxBinID = candidate
				}
			}
			if maxBinID > 0 {
				if err := s.IndexStore().Put(&reserve.BinItem{
					Bin:   uint8(bin),
					BinID: maxBinID,
				}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed writing final binID counters: %v", err)
	}

	// Update the reserve's in-memory size counter.
	st.AddReserveSize(total)

	return total
}

// logProgress logs insertion progress every 10 seconds until done is closed.
func logProgress(t *testing.T, counter *atomic.Int64, target int, start time.Time, done <-chan struct{}) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			n := counter.Load()
			rate := float64(n) / time.Since(start).Seconds()
			t.Logf("  %d / %d chunks (%.0f chunks/sec, %.1f GB, %v elapsed)",
				n, target, rate,
				float64(n)*4096/float64(1<<30),
				time.Since(start).Round(time.Second))
		}
	}
}

func TestGenerateBenchData(t *testing.T) {
	const (
		totalChunks    = 15_000_000
		numBatches     = 10_000 // chunks spread across this many batch IDs
		evictPerRound  = 100    // batches evicted per churn round
		churnRounds    = 100    // number of evict-and-refill rounds
	)

	// Use production shard count (TestMain sets it to 4).
	storer.ReplaceSharkyShardLimit(32)
	defer storer.ReplaceSharkyShardLimit(4)

	dir := benchDataDir()
	storePath := benchStorePath()
	metaPath := benchMetaPath()

	// Skip if data already exists.
	if _, err := os.Stat(metaPath); err == nil {
		t.Skipf("bench data already exists at %s; delete to regenerate", dir)
	}

	if err := os.MkdirAll(dir, 0o777); err != nil {
		t.Fatal(err)
	}

	baseAddr := swarm.RandAddress(t)
	opts := dbTestOps(baseAddr, totalChunks+1_000_000, nil, nil, time.Second)
	opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }
	opts.ReserveCapacityDoubling = 2

	st, err := storer.New(context.Background(), storePath, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	timeVar := uint64(time.Now().UnixNano())

	// Phase 1: Initial bulk insert with chunks spread across numBatches batch IDs.
	t.Logf("phase 1: inserting %d chunks across %d batches...", totalChunks, numBatches)
	genStart := time.Now()

	batchIDs := generateBatchIDs(numBatches)
	totalInserted := insertChunks(t, st, batchIDs, totalChunks, timeVar)

	t.Logf("phase 1 done: %d chunks (%.1f GB), took %v",
		totalInserted, float64(totalInserted)*4096/float64(1<<30),
		time.Since(genStart).Round(time.Second))

	// Phase 2: Churn — evict some batches, refill with new chunks.
	// Each round evicts evictPerRound batches (~1% of chunks) and inserts
	// replacements with fresh batch IDs. Over churnRounds rounds this
	// scrambles the binID→sharky slot correlation.

	t.Logf("phase 2: %d churn rounds (evict %d batches/round)...", churnRounds, evictPerRound)
	churnStart := time.Now()

	chunksPerBatch := int(totalInserted) / numBatches
	batchIdx := 0 // index into batchIDs for which batches to evict next

	for round := range churnRounds {
		// Evict evictPerRound batches synchronously.
		for i := range evictPerRound {
			idx := batchIdx + i
			if idx >= len(batchIDs) {
				break
			}
			evicted, err := st.Reserve().EvictBatchBin(context.Background(), batchIDs[idx], math.MaxInt, swarm.MaxBins)
			if err != nil {
				t.Fatalf("round %d: evict batch: %v", round, err)
			}
			_ = evicted
		}

		// Insert replacement chunks with fresh batch IDs.
		newBatchIDs := generateBatchIDs(evictPerRound)
		refillCount := evictPerRound * chunksPerBatch
		n := insertChunks(t, st, newBatchIDs, refillCount, timeVar)

		// Replace evicted batch IDs with new ones for potential future eviction.
		copy(batchIDs[batchIdx:batchIdx+evictPerRound], newBatchIDs)
		batchIdx += evictPerRound
		if batchIdx >= len(batchIDs) {
			batchIdx = 0
		}

		totalInserted = int64(st.ReserveSize())

		if (round+1)%10 == 0 {
			t.Logf("  round %d/%d: evicted %d batches, inserted %d chunks, reserve size %d (%v elapsed)",
				round+1, churnRounds, evictPerRound, n, totalInserted,
				time.Since(churnStart).Round(time.Second))
		}
	}

	t.Logf("phase 2 done: reserve size %d, took %v",
		totalInserted, time.Since(churnStart).Round(time.Second))

	// Write metadata for the benchmark to use.
	meta := benchDataMeta{
		BaseAddr:    baseAddr.String(),
		TimeVar:     timeVar,
		TotalChunks: int(totalInserted),
	}
	metaBytes, _ := json.Marshal(meta)
	if err := os.WriteFile(metaPath, metaBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote metadata to %s", metaPath)
}

// BenchmarkReserveSample compares ReserveSample and ReserveSampleByShard on
// pre-generated data. Generate data first with TestGenerateBenchData, then:
//
//	systemd-run --user --scope -p MemoryMax=4G \
//	  BENCH_DATA_DIR=/home/mac/benchdata \
//	  go test ./pkg/storer/ -run '^$' -bench BenchmarkReserveSample \
//	  -benchtime 1x -v -timeout 0
func BenchmarkReserveSample(b *testing.B) {
	// Use production shard count (TestMain sets it to 4).
	storer.ReplaceSharkyShardLimit(32)
	defer storer.ReplaceSharkyShardLimit(4)

	metaPath := benchMetaPath()
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		b.Skipf("no bench data found at %s; run TestGenerateBenchData first", metaPath)
	}
	var meta benchDataMeta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		b.Fatalf("bad metadata: %v", err)
	}

	baseAddr, err := swarm.ParseHexAddress(meta.BaseAddr)
	if err != nil {
		b.Fatalf("bad base address in metadata: %v", err)
	}

	opts := dbTestOps(baseAddr, meta.TotalChunks+1_000_000, nil, nil, time.Second)
	opts.ValidStamp = func(ch swarm.Chunk) (swarm.Chunk, error) { return ch, nil }
	opts.ReserveCapacityDoubling = 2

	st, err := storer.New(context.Background(), benchStorePath(), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			b.Errorf("close: %v", err)
		}
	}()

	b.Logf("opened store: %d chunks (%.1f GB)",
		meta.TotalChunks, float64(meta.TotalChunks)*4096/float64(1<<30))

	var (
		committedDepth uint8 = 2
		anchor                = swarm.RandAddressAt(b, baseAddr, int(committedDepth)).Bytes()
	)

	benchSample := func(b *testing.B, sampleFn func() (storer.Sample, error)) {
		for range b.N {
			syscrBefore, readBefore := readProcIO()
			sample, err := sampleFn()
			syscrAfter, readAfter := readProcIO()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(sample.Stats.TotalIterated), "chunks_iterated")
			b.ReportMetric(float64(syscrAfter-syscrBefore), "read_syscalls")
			b.ReportMetric(float64(readAfter-readBefore)/float64(1<<20), "read_MiB")
			b.ReportMetric(sample.Stats.ChunkLoadDuration.Seconds(), "chunk_load_sec")
			b.ReportMetric(sample.Stats.TaddrDuration.Seconds(), "taddr_sec")
			b.ReportMetric(sample.Stats.IterationDuration.Seconds(), "iter_sec")
			b.ReportMetric(sample.Stats.ValidStampDuration.Seconds(), "stamp_valid_sec")
		}
	}

	b.Run("ReserveSample", func(b *testing.B) {
		benchSample(b, func() (storer.Sample, error) {
			return st.ReserveSample(context.TODO(), anchor, committedDepth, meta.TimeVar, nil)
		})
	})

	b.Run("ReserveSampleByShard", func(b *testing.B) {
		benchSample(b, func() (storer.Sample, error) {
			return st.ReserveSampleByShard(context.TODO(), anchor, committedDepth, meta.TimeVar, nil)
		})
	})
}

func readProcIO() (syscr, readBytes int64) {
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "syscr:") {
			fmt.Sscanf(line, "syscr: %d", &syscr)
		}
		if strings.HasPrefix(line, "read_bytes:") {
			fmt.Sscanf(line, "read_bytes: %d", &readBytes)
		}
	}
	return
}

func assertSampleNoErrors(t *testing.T, sample storer.Sample) {
	t.Helper()

	if sample.Stats.ChunkLoadFailed != 0 {
		t.Fatalf("got unexpected failed chunk loads")
	}
	if sample.Stats.RogueChunk != 0 {
		t.Fatalf("got unexpected rogue chunks")
	}
	if sample.Stats.StampLoadFailed != 0 {
		t.Fatalf("got unexpected failed stamp loads")
	}
	if sample.Stats.InvalidStamp != 0 {
		t.Fatalf("got unexpected invalid stamps")
	}
}
