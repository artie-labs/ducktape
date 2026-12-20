package ducktape

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"
)

type Client struct {
	baseURL    string
	transport  *http2.Transport
	httpClient *http.Client
	authToken  string
}

type ClientOption func(*Client)

func WithAuthToken(token string) ClientOption {
	return func(c *Client) {
		c.authToken = token
	}
}

func NewClient(baseURL string, opts ...ClientOption) *Client {
	tr := &http2.Transport{
		AllowHTTP: true,
		// Below the server's 2m idle timeout, so the client closes idle connections first and a request doesn't race the
		// server's idle GOAWAY. Appends don't share these connections (see doOnOwnConnection).
		IdleConnTimeout: 90 * time.Second,
		DialTLSContext: func(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	c := &Client{baseURL: baseURL, transport: tr, httpClient: &http.Client{Transport: tr}}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) setAuthHeader(req *http.Request) {
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
}

func (c *Client) Ping(
	ctx context.Context,
	connectionString string,
) error {
	url := fmt.Sprintf("%s%s", c.baseURL, PingRoute)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}

	req.Header.Set(DuckDBConnectionStringHeader, connectionString)
	c.setAuthHeader(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to ping duckdb: %s", resp.Status)
	}

	return nil
}

func (c *Client) Execute(
	ctx context.Context,
	request ExecuteRequest,
	connectionString string,
	marshalFunc func(r ExecuteRequest) ([]byte, error),
	unmarshalFunc func(r []byte) (*ExecuteResponse, error),
) (*ExecuteResponse, error) {
	url := fmt.Sprintf("%s%s", c.baseURL, ExecuteRoute)
	body, err := marshalFunc(request)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(DuckDBConnectionStringHeader, connectionString)
	c.setAuthHeader(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return unmarshalFunc(responseBody)
}

func (c *Client) Query(
	ctx context.Context,
	request QueryRequest,
	connectionString string,
	marshalFunc func(r QueryRequest) ([]byte, error),
	unmarshalFunc func(r []byte) (*QueryResponse, error),
) (*QueryResponse, error) {
	url := fmt.Sprintf("%s%s", c.baseURL, QueryRoute)
	body, err := marshalFunc(request)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(DuckDBConnectionStringHeader, connectionString)
	c.setAuthHeader(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return unmarshalFunc(responseBody)
}

// Append streams rows from streamIterator to the server. It waits for streamIterator to return, so the iterator
// shouldn't block.
func (c *Client) Append(
	ctx context.Context,
	connectionString string,
	database string,
	schema string,
	table string,
	streamIterator iter.Seq[RowMessageResult],
	marshalFunc func(r RowMessage) ([]byte, error),
	unmarshalFunc func(r []byte) (*AppendResponse, error),
) (*AppendResponse, error) {
	headers := map[string]string{
		DuckDBConnectionStringHeader: connectionString,
		DuckDBDatabaseHeader:         database,
		DuckDBSchemaHeader:           schema,
		DuckDBTableHeader:            table,
	}
	encoded := func(yield func([]byte, error) bool) {
		for result := range streamIterator {
			if result.Err != nil {
				yield(nil, fmt.Errorf("error in row message result: %w", result.Err))
				return
			}
			bytes, err := marshalFunc(result.Row)
			if !yield(bytes, err) {
				return
			}
			if err != nil {
				return
			}
		}
	}
	return streamAppend(ctx, c, AppendRoute, headers, encoded, true, unmarshalFunc)
}

// AppendArrow streams an Arrow IPC stream into a DuckDB or MotherDuck table. chunks are written back to back and must
// form one complete IPC stream (ending with an EOS marker, e.g. from ipc.Writer.Close): a schema whose field names
// match the target table's columns, then record batches.
func (c *Client) AppendArrow(
	ctx context.Context,
	connectionString string,
	database string,
	schema string,
	table string,
	chunks iter.Seq2[[]byte, error],
	unmarshalFunc func(r []byte) (*AppendResponse, error),
) (*AppendResponse, error) {
	headers := map[string]string{
		DuckDBConnectionStringHeader: connectionString,
		DuckDBDatabaseHeader:         database,
		DuckDBSchemaHeader:           schema,
		DuckDBTableHeader:            table,
	}
	return streamAppend(ctx, c, AppendArrowRoute, headers, chunks, false, unmarshalFunc)
}

// ZerobusTarget is the Databricks table a Zerobus append writes to, and the service principal it writes as.
type ZerobusTarget struct {
	// Endpoint is the workspace's Zerobus endpoint, such as https://<id>.zerobus.<region>.cloud.databricks.com.
	Endpoint string
	// WorkspaceURL is the workspace URL, used to get OAuth tokens.
	WorkspaceURL string
	// Table is catalog.schema.table.
	Table        string
	ClientID     string
	ClientSecret string
}

// AppendZerobusArrow streams an Arrow IPC stream into a Databricks table through Zerobus's Arrow Flight path. chunks
// are written back to back and must form one complete IPC stream (ending with an EOS marker, e.g. from
// ipc.Writer.Close): a schema matching the table's columns, then record batches. Ducktape sends the batches to Zerobus
// with zstd compression. It returns once Zerobus has acknowledged every row, and delivery is at-least-once: a failed
// append may have written some rows, so a retry can write them twice.
func (c *Client) AppendZerobusArrow(
	ctx context.Context,
	target ZerobusTarget,
	chunks iter.Seq2[[]byte, error],
	unmarshalFunc func(r []byte) (*AppendResponse, error),
) (*AppendResponse, error) {
	return streamAppend(ctx, c, ZerobusAppendArrowRoute, target.headers(), chunks, false, unmarshalFunc)
}

// CheckZerobus opens a Zerobus stream for target's table and closes it without writing a row. It returns an error when
// the endpoint, the client secret, the table or the service principal's access to it is wrong.
func (c *Client) CheckZerobus(ctx context.Context, target ZerobusTarget) error {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+ZerobusCheckRoute, nil)
	if err != nil {
		return err
	}
	for key, value := range target.headers() {
		req.Header.Set(key, value)
	}
	c.setAuthHeader(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read the zerobus check response: %w", err)
	}
	var response ZerobusCheckResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return fmt.Errorf("failed to parse the zerobus check response (%s): %w", resp.Status, err)
	}
	if response.Error != nil {
		return fmt.Errorf("zerobus check failed: %s", *response.Error)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("zerobus check failed: %s", resp.Status)
	}
	return nil
}

func (t ZerobusTarget) headers() map[string]string {
	return map[string]string{
		ZerobusEndpointHeader:     t.Endpoint,
		ZerobusWorkspaceURLHeader: t.WorkspaceURL,
		ZerobusTableHeader:        t.Table,
		ZerobusClientIDHeader:     t.ClientID,
		ZerobusClientSecretHeader: t.ClientSecret,
	}
}

// streamAppend streams rows to route back to back, with a newline after each one when newline is set (NDJSON). An
// error from rows stops the append. It waits for rows to return, so the iterator shouldn't block.
func streamAppend(
	ctx context.Context,
	c *Client,
	route string,
	headers map[string]string,
	rows iter.Seq2[[]byte, error],
	newline bool,
	unmarshalFunc func(r []byte) (*AppendResponse, error),
) (*AppendResponse, error) {
	url := fmt.Sprintf("%s%s", c.baseURL, route)
	req, err := http.NewRequestWithContext(ctx, "POST", url, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/octet-stream")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	c.setAuthHeader(req)

	pr, pw := io.Pipe()

	// streamErr is an error from the iterator. It's only read after done is closed.
	var streamErr error
	// stopped tells the writer the request is over, so it stops pulling rows instead of filling its buffer first.
	var stopped atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		bw := bufio.NewWriterSize(pw, RecommendedBufferSize)
		for bytes, err := range rows {
			if stopped.Load() {
				return
			}
			if err != nil {
				streamErr = err
				pw.CloseWithError(err)
				return
			}
			if _, err = bw.Write(bytes); err != nil {
				pw.CloseWithError(err)
				return
			}
			if !newline {
				continue
			}
			if err = bw.WriteByte('\n'); err != nil {
				pw.CloseWithError(err)
				return
			}
		}
		if err := bw.Flush(); err != nil {
			pw.CloseWithError(err)
			return
		}
		pw.Close()
	}()

	req.Body = pr

	appendResp, err := func() (*AppendResponse, error) {
		resp, err := c.doOnOwnConnection(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		responseBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		return unmarshalFunc(responseBody)
	}()

	// The request is over. Stop the writer before its next row and unblock a write in progress, then wait for it, so
	// streamErr is safe to read and the iterator isn't running once Append returns.
	stopped.Store(true)
	pr.Close()
	<-done

	// The iterator's own error explains the failure better than whatever the HTTP request saw, unless the server
	// answered with its own error first.
	if streamErr != nil && (appendResp == nil || appendResp.Error == nil) {
		return nil, streamErr
	}
	return appendResp, err
}

// doOnOwnConnection sends req on a new HTTP/2 connection that nothing else uses, and closes the connection once the
// response body is closed.
//
// HTTP/2 streams on one connection share its flow-control window. An append the server has stopped reading (MotherDuck
// is stalled) keeps its share of that window full, so enough of them would starve every other append on the
// connection. On its own connection, an append can only hold up itself.
func (c *Client) doOnOwnConnection(req *http.Request) (*http.Response, error) {
	addr := req.URL.Host
	if req.URL.Port() == "" {
		port := "80"
		if req.URL.Scheme == "https" {
			port = "443"
		}
		addr = net.JoinHostPort(req.URL.Hostname(), port)
	}
	var d net.Dialer
	conn, err := d.DialContext(req.Context(), "tcp", addr)
	if err != nil {
		return nil, err
	}
	cc, err := c.transport.NewClientConn(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	resp, err := cc.RoundTrip(req)
	if err != nil {
		cc.Close()
		return nil, err
	}
	resp.Body = &connClosingBody{ReadCloser: resp.Body, conn: cc}
	return resp, nil
}

type connClosingBody struct {
	io.ReadCloser
	conn *http2.ClientConn
}

func (b *connClosingBody) Close() error {
	err := b.ReadCloser.Close()
	b.conn.Close()
	return err
}
