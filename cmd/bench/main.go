package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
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
	format := flag.String("format", "ndjson", "Wire format: ndjson or arrow")
	batchRows := flag.Int("batch-rows", 10_000, "Rows per Arrow record batch (arrow format only)")
	flag.Parse()

	if *format != "ndjson" {
		if *format != "arrow" {
			log.Fatalf("unsupported format %q: must be ndjson or arrow", *format)
		}
	}
	if *batchRows <= 0 {
		log.Fatalf("batch-rows must be positive, got %d", *batchRows)
	}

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

	var nextRowID uint64
	for i := 0; i < *concurrency; i++ {
		workerID := i
		workerRows := rowsPerWorker
		if workerID < extraRows {
			workerRows++
		}
		startRowID := nextRowID
		nextRowID += uint64(workerRows)
		g.Go(func() error {
			// Create a new client per worker to avoid HTTP/2 connection contention
			workerClient := ducktape.NewClient(*ducktapeURL)

			rowIndex := startRowID
			var workerRowsAppended uint64
			generatePayload := strings.Repeat("x", *rowSize)
			var workerBytesWritten uint64
			var appendResp *ducktape.AppendResponse
			var err error

			if *format == "arrow" {
				appendResp, err = appendArrowWorker(
					ctx,
					workerClient,
					*dsn,
					*database,
					*schema,
					*table,
					workerID,
					int64(rowIndex),
					workerRows,
					*batchRows,
					generatePayload,
					&workerBytesWritten,
					&workerRowsAppended,
				)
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

				appendResp, err = workerClient.Append(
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
					func(r []byte) (*ducktape.AppendResponse, error) {
						var resp ducktape.AppendResponse
						if err := json.Unmarshal(r, &resp); err != nil {
							return nil, err
						}
						return &resp, nil
					},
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
			if appendResp != nil {
				if appendResp.Error != nil {
					return fmt.Errorf("worker %d: server error: %s", workerID, *appendResp.Error)
				}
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

var benchArrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "created_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
	{Name: "user_id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "event_type", Type: arrow.BinaryTypes.String},
	{Name: "metadata", Type: arrow.BinaryTypes.String},
	{Name: "payload", Type: arrow.BinaryTypes.String},
}, nil)

var benchTimestamp = arrow.Timestamp(time.Date(2024, 11, 15, 10, 30, 0, 0, time.UTC).UnixMicro())

func appendArrowWorker(
	ctx context.Context,
	client *ducktape.Client,
	dsn string,
	database string,
	schema string,
	table string,
	workerID int,
	startRowID int64,
	totalRows int,
	batchRows int,
	payload string,
	bytesWritten *uint64,
	rowsAppended *uint64,
) (*ducktape.AppendResponse, error) {
	chunks := func(yield func([]byte, error) bool) {
		var buf bytes.Buffer
		writer := ipc.NewWriter(&buf, ipc.WithSchema(benchArrowSchema))
		defer writer.Close()
		builder := array.NewRecordBuilder(memory.DefaultAllocator, benchArrowSchema)
		defer builder.Release()

		idB := builder.Field(0).(*array.Int64Builder)
		tsB := builder.Field(1).(*array.TimestampBuilder)
		userB := builder.Field(2).(*array.Int64Builder)
		evtB := builder.Field(3).(*array.StringBuilder)
		metaB := builder.Field(4).(*array.StringBuilder)
		payloadB := builder.Field(5).(*array.StringBuilder)

		for written := 0; written < totalRows; {
			n := min(batchRows, totalRows-written)
			for j := 0; j < n; j++ {
				rowID := startRowID + int64(written+j)
				idB.Append(rowID)
				tsB.Append(benchTimestamp)
				userB.Append(rowID % 1000)
				evtB.Append("benchmark_event")
				metaB.Append(fmt.Sprintf(`{"worker":%d,"index":%d}`, workerID, rowID))
				payloadB.Append(payload)
			}
			rec := builder.NewRecordBatch()
			err := writer.Write(rec)
			rec.Release()
			if err != nil {
				yield(nil, err)
				return
			}
			chunk := bytes.Clone(buf.Bytes())
			buf.Reset()
			*bytesWritten += uint64(len(chunk))
			*rowsAppended += uint64(n)
			written += n
			if !yield(chunk, nil) {
				return
			}
		}

		if err := writer.Close(); err != nil {
			yield(nil, err)
			return
		}
		if buf.Len() > 0 {
			chunk := bytes.Clone(buf.Bytes())
			*bytesWritten += uint64(len(chunk))
			yield(chunk, nil)
		}
	}

	return client.AppendArrow(ctx, dsn, database, schema, table, chunks, func(r []byte) (*ducktape.AppendResponse, error) {
		var resp ducktape.AppendResponse
		if err := json.Unmarshal(r, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	})
}
