package topicreadercommon

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
)

func TestReadResponseMessageDurations(t *testing.T) {
	readError := errors.New("decoder failed after producing data")
	for _, tc := range []struct {
		name                string
		codec               rawtopiccommon.Codec
		setupError, readErr error
		enabled, observed   bool
	}{
		{name: "compressed", codec: rawtopiccommon.CodecGzip, enabled: true, observed: true},
		{name: "setup EOF", codec: rawtopiccommon.CodecGzip, setupError: io.EOF, enabled: true, observed: true},
		{name: "data and error", codec: rawtopiccommon.CodecGzip, readErr: readError, enabled: true, observed: true},
		{name: "RAW", codec: rawtopiccommon.CodecRaw, enabled: true},
		{name: "disabled", codec: rawtopiccommon.CodecGzip},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoders := NewMultiDecoder()
			created := 0
			decoders.AddDecoder(tc.codec, func(src io.Reader) (io.Reader, error) {
				created++
				if tc.setupError != nil {
					return nil, tc.setupError
				}

				return durationReadFunc(func(p []byte) (int, error) {
					n, err := src.Read(p)
					if tc.readErr != nil {
						return n, tc.readErr
					}

					return n, err
				}), nil
			})
			var samples []config.TopicMessageDurations
			var record config.RecordTopicMessageDurations
			var msg *PublicMessage
			var terminal error
			if tc.enabled {
				record = func(topic string, sample config.TopicMessageDurations) {
					require.Equal(t, "/orders", topic)
					samples = append(samples, sample)
					_, terminal = msg.Read(nil)
				}
			}
			var sessions PartitionSessionStorage
			require.NoError(t, sessions.Add(&PartitionSession{Topic: "/orders"}))
			response := &rawtopicreader.ReadResponse{PartitionData: []rawtopicreader.PartitionData{{
				Batches: []rawtopicreader.Batch{{
					Codec: tc.codec, MessageData: []rawtopicreader.MessageData{
						{Data: []byte("read")}, {Offset: 1, Data: []byte("unread")},
					},
				}},
			}}}
			batches, err := ReadRawBatchesToPublicBatches(response, &sessions, decoders, record)
			require.NoError(t, err)
			require.Empty(t, samples)
			require.Zero(t, created)

			msg = batches[0].Messages[0]
			content, err := io.ReadAll(msg)
			switch {
			case tc.setupError != nil:
				require.ErrorIs(t, err, tc.setupError)
				require.Empty(t, content)
			case tc.readErr != nil:
				require.ErrorIs(t, err, tc.readErr)
				require.Equal(t, "read", string(content))
			default:
				require.NoError(t, err)
				require.Equal(t, "read", string(content))
				err = io.EOF
			}
			n, again := msg.Read(make([]byte, 1))
			require.Zero(t, n)
			require.Equal(t, err, again)
			require.Equal(t, 1, created)
			if tc.observed {
				require.Len(t, samples, 1)
				require.Equal(t, err, terminal)
				require.Equal(t, tc.codec, samples[0].Codec)
				require.Equal(t, tc.setupError != nil || tc.readErr != nil, samples[0].Failed)
				require.GreaterOrEqual(t, samples[0].Processing, samples[0].Compression)
			} else {
				require.Empty(t, samples)
			}
		})
	}
}

type durationReadFunc func([]byte) (int, error)

func (f durationReadFunc) Read(p []byte) (int, error) { return f(p) }
