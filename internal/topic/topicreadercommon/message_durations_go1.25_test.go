//go:build go1.25

package topicreadercommon

import (
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func TestMessageDurationsExcludeIdleTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneTimeReader(func() io.Reader {
			time.Sleep(2 * time.Second)
			src := iotest.DataErrReader(strings.NewReader("ab"))

			return durationReadFunc(func(p []byte) (int, error) {
				time.Sleep(3 * time.Second)

				return src.Read(p)
			})
		})
		var samples []config.TopicMessageDurations
		r.measureDurations(func(_ string, sample config.TopicMessageDurations) {
			samples = append(samples, sample)
		}, "/orders", rawtopiccommon.CodecGzip, 7*time.Second)

		time.Sleep(time.Hour)
		buf := make([]byte, 1)
		n, err := r.Read(buf)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Empty(t, samples)

		time.Sleep(time.Hour)
		n, err = r.Read(buf)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, n)
		require.Equal(t, []config.TopicMessageDurations{{
			Codec: rawtopiccommon.CodecGzip, Processing: 15 * time.Second, Compression: 8 * time.Second,
		}}, samples)
	})
}
