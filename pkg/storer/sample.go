// Copyright 2023 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package storer

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash"
	"math/big"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/bmt"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/sharky"
	"github.com/ethersphere/bee/v2/pkg/soc"
	chunk "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/chunkstamp"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/chunkstore"
	"github.com/ethersphere/bee/v2/pkg/storer/internal/reserve"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"golang.org/x/sync/errgroup"
)

const SampleSize = 16

// maxChunksPerBucket is the maximum number of chunks in a single bucket
// during shard-sequential sampling. Buckets are formed by splitting each
// shard's slot-sorted chunks into fixed-size groups.
const maxChunksPerBucket = 1 << 16

type SampleItem struct {
	TransformedAddress swarm.Address
	ChunkAddress       swarm.Address
	ChunkData          []byte
	Stamp              *postage.Stamp
}

type Sample struct {
	Stats SampleStats
	Items []SampleItem
}

// ReserveSample generates the sample of reserve storage of a node required for the
// storage incentives agent to participate in the lottery round. In order to generate
// this sample we need to iterate through all the chunks in the node's reserve and
// calculate the transformed hashes of all the chunks using the anchor as the salt.
// In order to generate the transformed hashes, we will use the std hmac keyed-hash
// implementation by using the anchor as the key. Nodes need to calculate the sample
// in the most optimal way and there are time restrictions. The lottery round is a
// time based round, so nodes participating in the round need to perform this
// calculation within the round limits.
// In order to optimize this we use a simple pipeline pattern:
// Iterate chunk addresses -> Get the chunk data and calculate transformed hash -> Assemble the sample
// If the node has doubled their capacity by some factor, sampling process need to only pertain to the
// chunks of the selected neighborhood as determined by the anchor and the "committed depth" and NOT the whole reserve.
// The committed depth is the sum of the radius and the doubling factor.
// For example, the committed depth is 11, but the local node has a doubling factor of 3, so the
// local radius will eventually drop to 8. The sampling must only consider chunks with proximity 11 to the anchor.
func (db *DB) ReserveSample(
	ctx context.Context,
	anchor []byte,
	committedDepth uint8,
	consensusTime uint64,
	minBatchBalance *big.Int,
) (Sample, error) {
	g, ctx := errgroup.WithContext(ctx)

	allStats := &SampleStats{}
	statsLock := sync.Mutex{}
	addStats := func(stats SampleStats) {
		statsLock.Lock()
		allStats.add(stats)
		statsLock.Unlock()
	}

	workers := max(4, runtime.NumCPU())
	t := time.Now()

	defer func() {
		duration := time.Since(t)
		err := g.Wait()
		db.recordReserveSampleMetrics(duration, allStats, workers, err)
	}()

	excludedBatchIDs, err := db.batchesBelowValue(minBatchBalance)
	if err != nil {
		db.logger.Error(err, "get batches below value")
	}

	allStats.BatchesBelowValueDuration = time.Since(t)

	chunkC := make(chan *reserve.ChunkBinItem, 3*workers)

	// Phase 1: Iterate chunk addresses
	g.Go(func() error {
		start := time.Now()
		stats := SampleStats{}
		defer func() {
			stats.IterationDuration = time.Since(start)
			close(chunkC)
			addStats(stats)
		}()

		err := db.reserve.IterateChunksItems(db.StorageRadius(), func(ch *reserve.ChunkBinItem) (bool, error) {
			if swarm.Proximity(ch.Address.Bytes(), anchor) < committedDepth {
				return false, nil
			}
			select {
			case chunkC <- ch:
				stats.TotalIterated++
				return false, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		})
		return err
	})

	// Phase 2: Get the chunk data and calculate transformed hash
	sampleItemChan := make(chan SampleItem, 3*workers)

	prefixHasherFactory := func() hash.Hash {
		return swarm.NewPrefixHasher(anchor)
	}

	db.logger.Debug("reserve sampler workers", "count", workers)

	for range workers {
		g.Go(func() error {
			wstat := SampleStats{}
			hasher := bmt.NewHasher(prefixHasherFactory)
			defer func() {
				addStats(wstat)
			}()

			for chItem := range chunkC {
				// exclude chunks who's batches balance are below minimum
				if _, found := excludedBatchIDs[string(chItem.BatchID)]; found {
					wstat.BelowBalanceIgnored++
					continue
				}

				// Skip chunks if they are not SOC or CAC
				if chItem.ChunkType != swarm.ChunkTypeSingleOwner &&
					chItem.ChunkType != swarm.ChunkTypeContentAddressed {
					wstat.RogueChunk++
					continue
				}

				chunkLoadStart := time.Now()

				chunk, err := db.ChunkStore().Get(ctx, chItem.Address)
				chunkLoadDuration := time.Since(chunkLoadStart)

				if err != nil {
					wstat.ChunkLoadFailed++
					db.logger.Debug("failed loading chunk", "chunk_address", chItem.Address, "error", err)
					continue
				}

				wstat.ChunkLoadDuration += chunkLoadDuration

				taddrStart := time.Now()
				taddr, err := transformedAddress(hasher, chunk, chItem.ChunkType)
				if err != nil {
					return err
				}
				wstat.TaddrDuration += time.Since(taddrStart)

				select {
				case sampleItemChan <- SampleItem{
					TransformedAddress: taddr,
					ChunkAddress:       chunk.Address(),
					ChunkData:          chunk.Data(),
					Stamp:              postage.NewStamp(chItem.BatchID, nil, nil, nil),
				}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			return nil
		})
	}

	go func() {
		_ = g.Wait()
		close(sampleItemChan)
	}()

	sampleItems := make([]SampleItem, 0, SampleSize)

	// insert function will insert the new item in its correct place. If the sample
	// size goes beyond what we need we omit the last item.
	insert := func(item SampleItem) {
		added := false
		for i, sItem := range sampleItems {
			if le(item.TransformedAddress, sItem.TransformedAddress) {
				sampleItems = append(sampleItems[:i+1], sampleItems[i:]...)
				sampleItems[i] = item
				added = true
				break
			} else if item.TransformedAddress.Compare(sItem.TransformedAddress) == 0 { // ensuring to pass the check order function of redistribution contract
				// replace the chunk at index if the chunk is CAC
				ch := swarm.NewChunk(item.ChunkAddress, item.ChunkData)
				_, err := soc.FromChunk(ch)
				if err != nil {
					sampleItems[i] = item
				}
				return
			}
		}
		if len(sampleItems) > SampleSize {
			sampleItems = sampleItems[:SampleSize]
		}
		if len(sampleItems) < SampleSize && !added {
			sampleItems = append(sampleItems, item)
		}
	}

	// Phase 3: Assemble the sample. Here we need to assemble only the first SampleSize
	// no of items from the results of the 2nd phase.
	// In this step stamps are loaded and validated only if chunk will be added to sample.
	stats := SampleStats{}
	for item := range sampleItemChan {
		currentMaxAddr := swarm.EmptyAddress
		if len(sampleItems) > 0 {
			currentMaxAddr = sampleItems[len(sampleItems)-1].TransformedAddress
		}

		if le(item.TransformedAddress, currentMaxAddr) || len(sampleItems) < SampleSize {
			stamp, err := chunkstamp.LoadWithBatchID(db.storage.IndexStore(), "reserve", item.ChunkAddress, item.Stamp.BatchID())
			if err != nil {
				stats.StampLoadFailed++
				db.logger.Debug("failed loading stamp", "chunk_address", item.ChunkAddress, "error", err)
				continue
			}

			ch := swarm.NewChunk(item.ChunkAddress, item.ChunkData).WithStamp(stamp)

			// check if the timestamp on the postage stamp is not later than the consensus time.
			if binary.BigEndian.Uint64(ch.Stamp().Timestamp()) > consensusTime {
				stats.NewIgnored++
				continue
			}

			stampValidStart := time.Now()
			if _, err := db.validStamp(ch); err != nil {
				stats.InvalidStamp++
				db.logger.Debug("invalid stamp for chunk", "chunk_address", ch.Address(), "error", err)
				continue
			}

			stampValidDuration := time.Since(stampValidStart)
			stats.ValidStampDuration += stampValidDuration

			item.Stamp = postage.NewStamp(stamp.BatchID(), stamp.Index(), stamp.Timestamp(), stamp.Sig())

			insert(item)
			stats.SampleInserts++
		}
	}
	addStats(stats)

	allStats.TotalDuration = time.Since(t)

	if err := g.Wait(); err != nil {
		db.logger.Info("reserve sampler finished with error", "err", err, "duration", time.Since(t), "storage_radius", committedDepth, "consensus_time_ns", consensusTime, "stats", fmt.Sprintf("%+v", allStats))

		return Sample{}, fmt.Errorf("sampler: failed creating sample: %w", err)
	}

	db.logger.Info("reserve sampler finished", "duration", time.Since(t), "storage_radius", committedDepth, "consensus_time_ns", consensusTime, "stats", fmt.Sprintf("%+v", allStats))

	return Sample{Stats: *allStats, Items: sampleItems}, nil
}

// chunkInfo holds the metadata needed to group and read chunks by shard.
type chunkInfo struct {
	Address   swarm.Address
	BatchID   []byte
	ChunkType swarm.ChunkType
	Location  sharky.Location
}

// sampleAccumulator is a thread-safe top-N accumulator for SampleItems,
// ordered by TransformedAddress. It keeps at most SampleSize items.
type sampleAccumulator struct {
	mu    sync.Mutex
	items []SampleItem
}

func newSampleAccumulator() *sampleAccumulator {
	return &sampleAccumulator{items: make([]SampleItem, 0, SampleSize)}
}

func (sa *sampleAccumulator) insert(item SampleItem) {
	sa.mu.Lock()
	defer sa.mu.Unlock()

	added := false
	for i, sItem := range sa.items {
		if le(item.TransformedAddress, sItem.TransformedAddress) {
			sa.items = append(sa.items[:i+1], sa.items[i:]...)
			sa.items[i] = item
			added = true
			break
		} else if item.TransformedAddress.Compare(sItem.TransformedAddress) == 0 {
			ch := swarm.NewChunk(item.ChunkAddress, item.ChunkData)
			if _, err := soc.FromChunk(ch); err != nil {
				sa.items[i] = item
			}
			return
		}
	}
	if len(sa.items) > SampleSize {
		sa.items = sa.items[:SampleSize]
	}
	if len(sa.items) < SampleSize && !added {
		sa.items = append(sa.items, item)
	}
}

func (sa *sampleAccumulator) isFull() bool {
	sa.mu.Lock()
	defer sa.mu.Unlock()
	return len(sa.items) >= SampleSize
}

func (sa *sampleAccumulator) maxAddr() swarm.Address {
	sa.mu.Lock()
	defer sa.mu.Unlock()
	if len(sa.items) > 0 {
		return sa.items[len(sa.items)-1].TransformedAddress
	}
	return swarm.EmptyAddress
}

// ReserveSampleByShard is a shard-sequential variant of ReserveSample.
// Instead of reading chunks in random order across all shards, it groups
// qualifying chunks by shard and reads them in slot order within each shard.
// This produces a sequential I/O pattern per shard, allowing OS readahead
// to pull shard data into the page cache efficiently.
func (db *DB) ReserveSampleByShard(
	ctx context.Context,
	anchor []byte,
	committedDepth uint8,
	consensusTime uint64,
	minBatchBalance *big.Int,
) (Sample, error) {

	allStats := &SampleStats{}
	t := time.Now()
	workers := max(4, runtime.NumCPU())

	defer func() {
		duration := time.Since(t)
		db.recordReserveSampleMetrics(duration, allStats, workers, nil)
	}()

	excludedBatchIDs, err := db.batchesBelowValue(minBatchBalance)
	if err != nil {
		db.logger.Error(err, "get batches below value")
	}
	allStats.BatchesBelowValueDuration = time.Since(t)

	// Phase 1: Index scan, retrieval index lookup & grouping by shard.
	shardBuckets, err := db.scanAndGroupByShard(anchor, committedDepth, excludedBatchIDs, allStats)
	if err != nil {
		return Sample{}, err
	}

	// Phase 2: Shard-sequential chunk loading, transform & sample assembly.
	acc := newSampleAccumulator()
	statsLock := sync.Mutex{}
	prefixHasherFactory := func() hash.Hash {
		return swarm.NewPrefixHasher(anchor)
	}

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	db.logger.Debug("reserve sampler by shard workers", "count", workers)

	for _, bucket := range shardBuckets {
		g.Go(func() error {
			wstat := db.processShardBucket(ctx, bucket, acc, prefixHasherFactory, consensusTime)
			statsLock.Lock()
			allStats.add(wstat)
			statsLock.Unlock()
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		allStats.TotalDuration = time.Since(t)
		db.logger.Info("reserve sampler by shard finished with error", "err", err, "duration", time.Since(t), "storage_radius", committedDepth, "consensus_time_ns", consensusTime, "stats", fmt.Sprintf("%+v", allStats))
		return Sample{}, fmt.Errorf("sampler: failed creating sample: %w", err)
	}

	allStats.TotalDuration = time.Since(t)
	db.logger.Info("reserve sampler by shard finished", "duration", time.Since(t), "storage_radius", committedDepth, "consensus_time_ns", consensusTime, "stats", fmt.Sprintf("%+v", allStats))

	return Sample{Stats: *allStats, Items: acc.items}, nil
}

// scanAndGroupByShard iterates reserve chunk index entries, looks up each
// chunk's sharky location, groups them by shard, sorts by slot, then splits
// into fixed-size buckets of at most maxChunksPerBucket entries. Each bucket
// contains chunks from a single shard in slot order.
func (db *DB) scanAndGroupByShard(
	anchor []byte,
	committedDepth uint8,
	excludedBatchIDs map[string]struct{},
	stats *SampleStats,
) ([][]chunkInfo, error) {

	phase1Start := time.Now()
	perShard := make([][]chunkInfo, sharkyNoOfShards)
	indexStore := db.storage.IndexStore()

	err := db.reserve.IterateChunksItems(db.StorageRadius(), func(ch *reserve.ChunkBinItem) (bool, error) {
		if swarm.Proximity(ch.Address.Bytes(), anchor) < committedDepth {
			return false, nil
		}
		stats.TotalIterated++

		if _, found := excludedBatchIDs[string(ch.BatchID)]; found {
			stats.BelowBalanceIgnored++
			return false, nil
		}
		if ch.ChunkType != swarm.ChunkTypeSingleOwner &&
			ch.ChunkType != swarm.ChunkTypeContentAddressed {
			stats.RogueChunk++
			return false, nil
		}

		rIdx := &chunkstore.RetrievalIndexItem{Address: ch.Address}
		if err := indexStore.Get(rIdx); err != nil {
			stats.ChunkLoadFailed++
			db.logger.Debug("failed looking up retrieval index", "chunk_address", ch.Address, "error", err)
			return false, nil
		}

		shard := rIdx.Location.Shard
		perShard[shard] = append(perShard[shard], chunkInfo{
			Address:   ch.Address,
			BatchID:   ch.BatchID,
			ChunkType: ch.ChunkType,
			Location:  rIdx.Location,
		})
		return false, nil
	})
	if err != nil {
		return nil, fmt.Errorf("sampler: phase 1 iteration: %w", err)
	}

	// Sort each shard's chunks by slot, then split into bounded buckets.
	var buckets [][]chunkInfo
	for i := range perShard {
		sort.Slice(perShard[i], func(a, b int) bool {
			return perShard[i][a].Location.Slot < perShard[i][b].Location.Slot
		})
		for len(perShard[i]) > 0 {
			end := min(len(perShard[i]), maxChunksPerBucket)
			buckets = append(buckets, perShard[i][:end])
			perShard[i] = perShard[i][end:]
		}
	}

	stats.IterationDuration = time.Since(phase1Start)
	return buckets, nil
}

// processShardBucket reads chunks for a single shard in slot order, computes
// transformed addresses, validates stamps, and inserts qualifying items into
// the accumulator. Returns per-worker stats.
func (db *DB) processShardBucket(
	ctx context.Context,
	bucket []chunkInfo,
	acc *sampleAccumulator,
	prefixHasherFactory func() hash.Hash,
	consensusTime uint64,
) SampleStats {

	wstat := SampleStats{}
	hasher := bmt.NewHasher(prefixHasherFactory)

	for _, info := range bucket {
		select {
		case <-ctx.Done():
			return wstat
		default:
		}

		chunkLoadStart := time.Now()
		buf := make([]byte, info.Location.Length)
		if err := db.storage.SharkyRead(ctx, info.Location, buf); err != nil {
			wstat.ChunkLoadFailed++
			db.logger.Debug("failed reading chunk from sharky", "chunk_address", info.Address, "error", err)
			continue
		}
		ch := swarm.NewChunk(info.Address, buf)
		wstat.ChunkLoadDuration += time.Since(chunkLoadStart)

		taddrStart := time.Now()
		taddr, err := transformedAddress(hasher, ch, info.ChunkType)
		if err != nil {
			db.logger.Debug("failed transforming address", "chunk_address", info.Address, "error", err)
			continue
		}
		wstat.TaddrDuration += time.Since(taddrStart)

		if acc.isFull() && !le(taddr, acc.maxAddr()) {
			continue
		}

		stamp, err := chunkstamp.LoadWithBatchID(db.storage.IndexStore(), "reserve", info.Address, info.BatchID)
		if err != nil {
			wstat.StampLoadFailed++
			db.logger.Debug("failed loading stamp", "chunk_address", info.Address, "error", err)
			continue
		}

		if binary.BigEndian.Uint64(stamp.Timestamp()) > consensusTime {
			wstat.NewIgnored++
			continue
		}

		stampValidStart := time.Now()
		if _, err := db.validStamp(ch.WithStamp(stamp)); err != nil {
			wstat.InvalidStamp++
			db.logger.Debug("invalid stamp for chunk", "chunk_address", ch.Address(), "error", err)
			continue
		}
		wstat.ValidStampDuration += time.Since(stampValidStart)

		acc.insert(SampleItem{
			TransformedAddress: taddr,
			ChunkAddress:       ch.Address(),
			ChunkData:          ch.Data(),
			Stamp:              postage.NewStamp(stamp.BatchID(), stamp.Index(), stamp.Timestamp(), stamp.Sig()),
		})
		wstat.SampleInserts++
	}

	return wstat
}

// less function uses the byte compare to check for lexicographic ordering
func le(a, b swarm.Address) bool {
	return bytes.Compare(a.Bytes(), b.Bytes()) == -1
}

func (db *DB) batchesBelowValue(until *big.Int) (map[string]struct{}, error) {
	res := make(map[string]struct{})

	if until == nil {
		return res, nil
	}

	err := db.batchstore.Iterate(func(b *postage.Batch) (bool, error) {
		if b.Value.Cmp(until) < 0 {
			res[string(b.ID)] = struct{}{}
		}
		return false, nil
	})

	return res, err
}

func transformedAddress(hasher *bmt.Hasher, chunk swarm.Chunk, chType swarm.ChunkType) (swarm.Address, error) {
	switch chType {
	case swarm.ChunkTypeContentAddressed:
		return transformedAddressCAC(hasher, chunk)
	case swarm.ChunkTypeSingleOwner:
		return transformedAddressSOC(hasher, chunk)
	default:
		return swarm.ZeroAddress, fmt.Errorf("chunk type [%v] is not valid", chType)
	}
}

func transformedAddressCAC(hasher *bmt.Hasher, chunk swarm.Chunk) (swarm.Address, error) {
	hasher.Reset()
	hasher.SetHeader(chunk.Data()[:bmt.SpanSize])

	_, err := hasher.Write(chunk.Data()[bmt.SpanSize:])
	if err != nil {
		return swarm.ZeroAddress, err
	}

	taddr, err := hasher.Hash(nil)
	if err != nil {
		return swarm.ZeroAddress, err
	}

	return swarm.NewAddress(taddr), nil
}

func transformedAddressSOC(hasher *bmt.Hasher, socChunk swarm.Chunk) (swarm.Address, error) {
	// Calculate transformed address from wrapped chunk
	cacChunk, err := soc.UnwrapCAC(socChunk)
	if err != nil {
		return swarm.ZeroAddress, err
	}
	taddrCac, err := transformedAddressCAC(hasher, cacChunk)
	if err != nil {
		return swarm.ZeroAddress, err
	}

	// Hash address and transformed address to make transformed address for this SOC
	sHasher := swarm.NewHasher()
	if _, err := sHasher.Write(socChunk.Address().Bytes()); err != nil {
		return swarm.ZeroAddress, err
	}
	if _, err := sHasher.Write(taddrCac.Bytes()); err != nil {
		return swarm.ZeroAddress, err
	}

	return swarm.NewAddress(sHasher.Sum(nil)), nil
}

type SampleStats struct {
	TotalDuration             time.Duration
	TotalIterated             int64
	IterationDuration         time.Duration
	SampleInserts             int64
	NewIgnored                int64
	InvalidStamp              int64
	BelowBalanceIgnored       int64
	TaddrDuration             time.Duration
	ValidStampDuration        time.Duration
	BatchesBelowValueDuration time.Duration
	RogueChunk                int64
	ChunkLoadDuration         time.Duration
	ChunkLoadFailed           int64
	StampLoadFailed           int64
}

func (s *SampleStats) add(other SampleStats) {
	s.TotalDuration += other.TotalDuration
	s.IterationDuration += other.IterationDuration
	s.SampleInserts += other.SampleInserts
	s.NewIgnored += other.NewIgnored
	s.InvalidStamp += other.InvalidStamp
	s.BelowBalanceIgnored += other.BelowBalanceIgnored
	s.TaddrDuration += other.TaddrDuration
	s.ValidStampDuration += other.ValidStampDuration
	s.BatchesBelowValueDuration += other.BatchesBelowValueDuration
	s.RogueChunk += other.RogueChunk
	s.ChunkLoadDuration += other.ChunkLoadDuration
	s.ChunkLoadFailed += other.ChunkLoadFailed
	s.StampLoadFailed += other.StampLoadFailed
	s.TotalIterated += other.TotalIterated
}

// RandSample returns Sample with random values.
func RandSample(t *testing.T, anchor []byte) Sample {
	t.Helper()

	chunks := make([]swarm.Chunk, SampleSize)
	for i := range SampleSize {
		ch := chunk.GenerateTestRandomChunk()
		if i%3 == 0 {
			ch = chunk.GenerateTestRandomSoChunk(t, ch)
		}
		chunks[i] = ch
	}

	sample, err := MakeSampleUsingChunks(chunks, anchor)
	if err != nil {
		t.Fatal(err)
	}

	return sample
}

// MakeSampleUsingChunks returns Sample constructed using supplied chunks.
func MakeSampleUsingChunks(chunks []swarm.Chunk, anchor []byte) (Sample, error) {
	prefixHasherFactory := func() hash.Hash {
		return swarm.NewPrefixHasher(anchor)
	}
	items := make([]SampleItem, len(chunks))
	for i, ch := range chunks {
		tr, err := transformedAddress(bmt.NewHasher(prefixHasherFactory), ch, getChunkType(ch))
		if err != nil {
			return Sample{}, err
		}

		items[i] = SampleItem{
			TransformedAddress: tr,
			ChunkAddress:       ch.Address(),
			ChunkData:          ch.Data(),
			Stamp:              newStamp(ch.Stamp()),
		}
	}

	sort.Slice(items, func(i, j int) bool {
		return items[i].TransformedAddress.Compare(items[j].TransformedAddress) == -1
	})

	return Sample{Items: items}, nil
}

func newStamp(s swarm.Stamp) *postage.Stamp {
	return postage.NewStamp(s.BatchID(), s.Index(), s.Timestamp(), s.Sig())
}

func getChunkType(chunk swarm.Chunk) swarm.ChunkType {
	if cac.Valid(chunk) {
		return swarm.ChunkTypeContentAddressed
	} else if soc.Valid(chunk) {
		return swarm.ChunkTypeSingleOwner
	}
	return swarm.ChunkTypeUnspecified
}

func (db *DB) recordReserveSampleMetrics(duration time.Duration, stats *SampleStats, workers int, err error) {
	status := "success"
	if err != nil {
		status = "failure"
	}
	db.metrics.ReserveSampleDuration.WithLabelValues(status).Observe(duration.Seconds())

	summaryMetrics := map[string]float64{
		"duration_seconds":                     duration.Seconds(),
		"chunks_iterated":                      float64(stats.TotalIterated),
		"chunks_load_failed":                   float64(stats.ChunkLoadFailed),
		"stamp_validations":                    float64(stats.SampleInserts),
		"invalid_stamps":                       float64(stats.InvalidStamp),
		"below_balance_ignored":                float64(stats.BelowBalanceIgnored),
		"workers":                              float64(workers),
		"chunks_per_second":                    float64(stats.TotalIterated) / duration.Seconds(),
		"stamp_validation_duration_seconds":    stats.ValidStampDuration.Seconds(),
		"batches_below_value_duration_seconds": stats.BatchesBelowValueDuration.Seconds(),
	}

	for metric, value := range summaryMetrics {
		db.metrics.ReserveSampleRunSummary.WithLabelValues(metric).Set(value)
	}

	db.metrics.ReserveSampleLastRunTimestamp.Set(float64(time.Now().Unix()))
}
