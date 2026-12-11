package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"golang.org/x/sync/errgroup"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

type WorkerStatistics struct {
	BytesWritten uint64
	RowsAppended uint64
	Elapsed      time.Duration
}

func main() {
	dsn := flag.String("dsn", "", "DuckDB connection string")
	database := flag.String("database", "benchmark", "Database name")
	schema := flag.String("schema", "main", "Schema name")
	table := flag.String("table", "benchmark_append", "Table name")
	ducktapeURL := flag.String("ducktape-url", "http://localhost:8080", "DuckTape URL")
	concurrency := flag.Int("concurrency", 1, "Number of concurrent append streams")
	numRows := flag.Int("num-rows", 1_000_000, "Number of rows to append")
	rowSize := flag.Int("row-size", 1024, "Size of each row in bytes")
	useArrow := flag.Bool("arrow", false, "Append through /api/append-arrow as Arrow record batches instead of NDJSON row messages")
	arrowBatchRows := flag.Int("arrow-batch-rows", 1000, "Rows per Arrow record batch with -arrow")
	flag.Parse()

	if *dsn == "" {
		log.Fatal("DSN is required")
	}

	if *ducktapeURL == "" {
		log.Fatal("DuckTape URL is required")
	}

	ctx := context.Background()

	// Create a client just for setup (ping and create table)
	setupClient := ducktape.NewClient(*ducktapeURL)
	err := setupClient.Ping(ctx, *dsn)
	if err != nil {
		log.Fatalf("failed to ping DuckTape: %v", err)
	}

	_, err = setupClient.Execute(ctx, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{
			{Query: fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
					id BIGINT PRIMARY KEY,
					created_at TIMESTAMP,
					user_id BIGINT,
					event_type VARCHAR,
					metadata VARCHAR,
					payload VARCHAR
				);`, *table)},
		}}, *dsn, func(r ducktape.ExecuteRequest) ([]byte, error) {
		return json.Marshal(r)
	}, func(r []byte) (*ducktape.ExecuteResponse, error) {
		var resp ducktape.ExecuteResponse
		if err := json.Unmarshal(r, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	})
	if err != nil {
		log.Fatalf("failed to execute: %v", err)
	}

	rowsPerWorker := *numRows / *concurrency
	extraRows := *numRows % *concurrency

	var (
		g                 errgroup.Group
		totalBytesWritten uint64
		totalRowsAppended uint64
		bytesWrittenMu    = make(chan struct{}, 1) // Use channel as a mutex
		workerStats       = make([]WorkerStatistics, *concurrency)
	)

	startTime := time.Now()

	for i := 0; i < *concurrency; i++ {
		workerID := i
		workerRows := rowsPerWorker
		if workerID < extraRows {
			workerRows++
		}
		g.Go(func() error {
			// Create a new client per worker to avoid HTTP/2 connection contention
			workerClient := ducktape.NewClient(*ducktapeURL)

			var rowIndex uint64 = uint64(workerID * rowsPerWorker)
			var workerRowsAppended uint64
			generatePayload := strings.Repeat("x", *rowSize)
			var workerBytesWritten uint64

			var err error
			if *useArrow {
				reader := newBenchRecordReader(workerID, rowIndex, workerRows, *arrowBatchRows, generatePayload)
				_, err = workerClient.AppendArrow(ctx, *dsn, *database, *schema, *table, reader, unmarshalAppendResponse)
				workerRowsAppended, workerBytesWritten = reader.rows, reader.bytes
				reader.Release()
			} else {
				streamIterator := func(yield func(ducktape.RowMessageResult) bool) {
					for j := 0; j < workerRows; j++ {
						rowValues := []any{
							rowIndex,
							"2024-11-15T10:30:00Z",
							rowIndex % 1000,
							"benchmark_event",
							fmt.Sprintf(`{"worker":%d,"index":%d}`, workerID, rowIndex),
							generatePayload,
						}
						if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: rowValues}}) {
							return
						}
						rowIndex++
						workerRowsAppended++
					}
				}

				_, err = workerClient.Append(
					ctx,
					*dsn,
					*database,
					*schema,
					*table,
					streamIterator,
					func(r ducktape.RowMessage) ([]byte, error) {
						bs, err := json.Marshal(r)
						if err == nil {
							workerBytesWritten += uint64(len(bs))
						}
						return bs, err
					},
					unmarshalAppendResponse,
				)
			}
			workerElapsed := time.Since(startTime)
			// Atomically update counters after append is done
			bytesWrittenMu <- struct{}{}
			totalBytesWritten += workerBytesWritten
			totalRowsAppended += workerRowsAppended
			workerStats[workerID] = WorkerStatistics{
				BytesWritten: workerBytesWritten,
				RowsAppended: workerRowsAppended,
				Elapsed:      workerElapsed,
			}
			<-bytesWrittenMu

			if err != nil {
				return fmt.Errorf("worker %d: %w", workerID, err)
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		log.Fatalf("append failed: %v", err)
	}

	elapsed := time.Since(startTime)
	bytesPerSecond := float64(totalBytesWritten) / elapsed.Seconds()
	rowsPerSecond := float64(totalRowsAppended) / elapsed.Seconds()
	log.Printf("Appended %d rows (%d workers) in %v", totalRowsAppended, *concurrency, elapsed)
	log.Printf("Total bytes written: %d (%.2f MiB)", totalBytesWritten, float64(totalBytesWritten)/(1024*1024))
	log.Printf("Throughput: %.2f bytes/sec (%.2f MiB/sec)", bytesPerSecond, bytesPerSecond/(1024*1024))
	log.Printf("Throughput: %.2f rows/sec", rowsPerSecond)
	for workerID, stat := range workerStats {
		log.Printf("Worker %d: %.2f bytes/sec (%.2f MiB/sec), %.2f rows/sec, elapsed %v seconds", workerID, float64(stat.BytesWritten)/stat.Elapsed.Seconds(), float64(stat.BytesWritten)/(1024*1024*stat.Elapsed.Seconds()), float64(stat.RowsAppended)/stat.Elapsed.Seconds(), stat.Elapsed.Seconds())
	}

}

func unmarshalAppendResponse(r []byte) (*ducktape.AppendResponse, error) {
	var resp ducktape.AppendResponse
	if err := json.Unmarshal(r, &resp); err != nil {
		return nil, err
	}
	if resp.Error != nil {
		return nil, fmt.Errorf("append failed: %s", *resp.Error)
	}
	return &resp, nil
}

var benchArrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "created_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
	{Name: "user_id", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "event_type", Type: arrow.BinaryTypes.String},
	{Name: "metadata", Type: arrow.BinaryTypes.String},
	{Name: "payload", Type: arrow.BinaryTypes.String},
}, nil)

// benchRecordReader generates the same rows as the NDJSON benchmark, batchRows at a time.
type benchRecordReader struct {
	builder   *array.RecordBuilder
	record    arrow.RecordBatch
	workerID  int
	next      uint64
	remaining int
	batchRows int
	payload   string
	createdAt arrow.Timestamp

	rows, bytes uint64
}

func newBenchRecordReader(workerID int, firstID uint64, rows, batchRows int, payload string) *benchRecordReader {
	return &benchRecordReader{
		builder:   array.NewRecordBuilder(memory.DefaultAllocator, benchArrowSchema),
		workerID:  workerID,
		next:      firstID,
		remaining: rows,
		batchRows: batchRows,
		payload:   payload,
		createdAt: arrow.Timestamp(time.Date(2024, 11, 15, 10, 30, 0, 0, time.UTC).UnixMicro()),
	}
}

func (r *benchRecordReader) Retain()               {}
func (r *benchRecordReader) Schema() *arrow.Schema { return benchArrowSchema }
func (r *benchRecordReader) Err() error            { return nil }

func (r *benchRecordReader) RecordBatch() arrow.RecordBatch { return r.record }
func (r *benchRecordReader) Record() arrow.RecordBatch      { return r.record }

func (r *benchRecordReader) Release() {
	if r.record != nil {
		r.record.Release()
		r.record = nil
	}
	r.builder.Release()
}

func (r *benchRecordReader) Next() bool {
	if r.record != nil {
		r.record.Release()
		r.record = nil
	}
	if r.remaining == 0 {
		return false
	}
	n := min(r.batchRows, r.remaining)
	for range n {
		r.builder.Field(0).(*array.Uint64Builder).Append(r.next)
		r.builder.Field(1).(*array.TimestampBuilder).Append(r.createdAt)
		r.builder.Field(2).(*array.Uint64Builder).Append(r.next % 1000)
		r.builder.Field(3).(*array.StringBuilder).Append("benchmark_event")
		r.builder.Field(4).(*array.StringBuilder).Append(fmt.Sprintf(`{"worker":%d,"index":%d}`, r.workerID, r.next))
		r.builder.Field(5).(*array.StringBuilder).Append(r.payload)
		r.next++
	}
	r.record = r.builder.NewRecordBatch()
	r.remaining -= n
	r.rows += uint64(n)
	for _, column := range r.record.Columns() {
		for _, buf := range column.Data().Buffers() {
			if buf != nil {
				r.bytes += uint64(buf.Len())
			}
		}
	}
	return true
}
