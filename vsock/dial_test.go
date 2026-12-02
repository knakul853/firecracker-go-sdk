// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//	http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package vsock

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func serveFakeVsock(t *testing.T, reply func(conn net.Conn)) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "vs")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "fc.vsock")
	l, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go reply(conn)
		}
	}()
	return path
}

func refuseConnection(conn net.Conn) {
	bufio.NewReader(conn).ReadString('\n')
	conn.Close()
}

func dialWithin(t *testing.T, limit time.Duration, dial func() (net.Conn, error)) (net.Conn, error) {
	t.Helper()
	type result struct {
		conn net.Conn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := dial()
		done <- result{conn, err}
	}()
	select {
	case r := <-done:
		return r.conn, r.err
	case <-time.After(limit):
		t.Fatalf("dial did not return within %s", limit)
		return nil, nil
	}
}

func TestDialStopsRetryingAfterRetryTimeout(t *testing.T) {
	path := serveFakeVsock(t, refuseConnection)

	start := time.Now()
	_, err := dialWithin(t, 3*time.Second, func() (net.Conn, error) {
		return Dial(path, 52,
			WithRetryTimeout(300*time.Millisecond),
			WithRetryInterval(10*time.Millisecond),
			WithAckMsgTimeout(50*time.Millisecond),
		)
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "vsock ack message failure")
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestDialContextCancelStopsRetrying(t *testing.T) {
	path := serveFakeVsock(t, refuseConnection)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err := dialWithin(t, 3*time.Second, func() (net.Conn, error) {
		return DialContext(ctx, path, 52,
			WithRetryTimeout(time.Hour),
			WithRetryInterval(10*time.Millisecond),
			WithAckMsgTimeout(50*time.Millisecond),
		)
	})

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDialClosesConnectionOnUnexpectedAck(t *testing.T) {
	closed := make(chan struct{}, 64)
	path := serveFakeVsock(t, func(conn net.Conn) {
		reader := bufio.NewReader(conn)
		reader.ReadString('\n')
		conn.Write([]byte("NOPE\n"))
		if _, err := reader.ReadByte(); err == io.EOF {
			closed <- struct{}{}
		}
		conn.Close()
	})

	_, err := dialWithin(t, 3*time.Second, func() (net.Conn, error) {
		return Dial(path, 52,
			WithRetryTimeout(100*time.Millisecond),
			WithRetryInterval(10*time.Millisecond),
			WithAckMsgTimeout(50*time.Millisecond),
		)
	})
	require.Error(t, err)

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("client kept the connection open after an unexpected ack")
	}
}

func TestDialSucceedsOnOKAck(t *testing.T) {
	path := serveFakeVsock(t, func(conn net.Conn) {
		bufio.NewReader(conn).ReadString('\n')
		conn.Write([]byte("OK 1073741824\n"))
	})

	conn, err := dialWithin(t, 3*time.Second, func() (net.Conn, error) {
		return Dial(path, 52, WithRetryInterval(10*time.Millisecond))
	})
	require.NoError(t, err)
	conn.Close()
}

func TestTemporaryNetErr(t *testing.T) {
	assert.True(t, isTemporaryNetErr(&ackError{cause: errors.New("ack")}))

	assert.False(t, isTemporaryNetErr(&connectMsgError{cause: errors.New("connect")}))
	assert.False(t, isTemporaryNetErr(errors.New("something else")))
	assert.False(t, isTemporaryNetErr(nil))
}
