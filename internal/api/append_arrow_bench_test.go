//go:build duckdb_arrow && (darwin || linux)

package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

var arrowBenchSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "created_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
	{Name: "user_id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "event_type", Type: arrow.BinaryTypes.String},
	{Name: "metadata", Type: arrow.BinaryTypes.String},
	{Name: "payload", Type: arrow.BinaryTypes.String},
}, nil)

// repeatBatchReader streams (schema + numBatches*batch + EOS) from pre-built byte slices with zero producer
// allocations so benchmark metrics isolate AppendArrow and DuckDB rather than client-side batch encoding.
type repeatBatchReader struct {
	schema []byte
	batch  []byte
	eos    []byte
	rem    int
	stage  int // 0=schema, 1=batches, 2=eos, 3=done
	cur    []byte
}

func newRepeatBatchReader(schema, batch, eos []byte, numBatches int) *repeatBatchReader {
	return &repeatBatchReader{
		schema: schema,
		batch:  batch,
		eos:    eos,
		rem:    numBatches,
		cur:    schema,
	}
}

func (r *repeatBatchReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		switch r.stage {
		case 0:
			r.stage = 1
			if r.rem > 0 {
				r.cur = r.batch
				r.rem--
			}
		case 1:
			if r.rem > 0 {
				r.cur = r.batch
				r.rem--
			} else {
				r.stage = 2
				r.cur = r.eos
			}
		case 2:
			r.stage = 3
			return 0, io.EOF
		default:
			return 0, io.EOF
		}
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

func buildRepeatableArrowIPC(tb testing.TB, batchRows, rowSize int) (schemaMsg, batchMsg, eos []byte) {
	tb.Helper()

	var schemaBuf bytes.Buffer
	sw := ipc.NewWriter(&schemaBuf, ipc.WithSchema(arrowBenchSchema))
	if err := sw.Close(); err != nil {
		tb.Fatalf("close schema writer: %v", err)
	}
	rawSchema := schemaBuf.Bytes()
	schemaMsg = bytes.Clone(rawSchema[:len(rawSchema)-8])
	eos = bytes.Clone(rawSchema[len(rawSchema)-8:])

	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(arrowBenchSchema))
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowBenchSchema)
	defer builder.Release()

	ts := arrow.Timestamp(time.Date(2024, 11, 15, 10, 30, 0, 0, time.UTC).UnixMicro())
	payload := strings.Repeat("x", rowSize)
	idB := builder.Field(0).(*array.Int64Builder)
	tsB := builder.Field(1).(*array.TimestampBuilder)
	userB := builder.Field(2).(*array.Int64Builder)
	evtB := builder.Field(3).(*array.StringBuilder)
	metaB := builder.Field(4).(*array.StringBuilder)
	payloadB := builder.Field(5).(*array.StringBuilder)

	for j := range batchRows {
		id := int64(j)
		idB.Append(id)
		tsB.Append(ts)
		userB.Append(id % 1000)
		evtB.Append("benchmark_event")
		metaB.Append(fmt.Sprintf(`{"index":%d}`, id))
		payloadB.Append(payload)
	}
	rec := builder.NewRecordBatch()
	if err := writer.Write(rec); err != nil {
		rec.Release()
		tb.Fatalf("write batch: %v", err)
	}
	rec.Release()
	if err := writer.Close(); err != nil {
		tb.Fatalf("close writer: %v", err)
	}
	full := buf.Bytes()
	batchMsg = bytes.Clone(full[len(schemaMsg) : len(full)-len(eos)])
	return schemaMsg, batchMsg, eos
}

func setupArrowBenchTable(tb testing.TB, dsn string) {
	tb.Helper()
	if _, err := Execute(context.Background(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{
			Query: `CREATE TABLE bench_items (
				id BIGINT,
				created_at TIMESTAMP,
				user_id BIGINT,
				event_type VARCHAR,
				metadata VARCHAR,
				payload VARCHAR
			)`,
		}},
	}); err != nil {
		tb.Fatalf("create table: %v", err)
	}
}

func maxRSSMiB() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	// Darwin reports ru_maxrss in bytes; Linux reports kilobytes.
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1024 * 1024)
	}
	return float64(ru.Maxrss) / 1024
}

// BenchmarkAppendArrow_1M_10kBatch streams 1,000,000 x 1KB rows (~1.04 GiB) in 100 batches of 10k rows.
func BenchmarkAppendArrow_1M_10kBatch(b *testing.B) {
	schemaMsg, batchMsg, eos := buildRepeatableArrowIPC(b, 10_000, 1024)
	runArrowAppendBench(b, schemaMsg, batchMsg, eos, 100, 1)
}

// BenchmarkAppendArrow_100k_200Batch streams 100,000 x 1KB rows (~104 MiB) in 500 small batches of 200 rows.
func BenchmarkAppendArrow_100k_200Batch(b *testing.B) {
	schemaMsg, batchMsg, eos := buildRepeatableArrowIPC(b, 200, 1024)
	runArrowAppendBench(b, schemaMsg, batchMsg, eos, 500, 1)
}

// BenchmarkAppendArrow_Concurrent4x250k streams 4 concurrent streams x 250k rows (~1.04 GiB total).
func BenchmarkAppendArrow_Concurrent4x250k(b *testing.B) {
	schemaMsg, batchMsg, eos := buildRepeatableArrowIPC(b, 10_000, 1024)
	runArrowAppendBench(b, schemaMsg, batchMsg, eos, 25, 4)
}

func runArrowAppendBench(b *testing.B, schemaMsg, batchMsg, eos []byte, numBatches, concurrency int) {
	b.Helper()
	ctx := context.Background()
	streamBytes := int64(len(schemaMsg) + len(batchMsg)*numBatches + len(eos))

	runtime.GC()
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		dsn := b.TempDir() + "/bench.db"
		setupArrowBenchTable(b, dsn)
		b.StartTimer()

		var wg sync.WaitGroup
		errCh := make(chan error, concurrency)
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := newRepeatBatchReader(schemaMsg, batchMsg, eos, numBatches)
				if _, _, err := AppendArrow(ctx, dsn, "bench", "main", "bench_items", r); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatalf("AppendArrow: %v", err)
		}
	}
	b.StopTimer()

	runtime.ReadMemStats(&msAfter)
	b.SetBytes(streamBytes * int64(concurrency))
	b.ReportMetric(float64(msAfter.NumGC-msBefore.NumGC)/float64(b.N), "gc/op")
	b.ReportMetric(float64(msAfter.PauseTotalNs-msBefore.PauseTotalNs)/1e6/float64(b.N), "gc-ms/op")
	b.ReportMetric(float64(msAfter.HeapInuse)/(1024*1024), "heap-inuse-MiB")
	b.ReportMetric(maxRSSMiB(), "maxrss-MiB")
}
