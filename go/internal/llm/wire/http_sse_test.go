package wire

import (
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

type noopSSEDecoder struct{}

func (noopSSEDecoder) Push(_ SSEEvent, _ *[]ModelEvent) *DecoderError { return nil }
func (noopSSEDecoder) Finish(_ *[]ModelEvent) *DecoderError           { return nil }

func TestP2_2_SSEModelStreamConcurrentNextAndCloseRace(t *testing.T) {
	for range 25 {
		pr, pw := io.Pipe()
		reqCtx, cancelReq := context.WithCancelCause(t.Context())
		opened := &OpenedSSEResponse{
			Response:  &http.Response{Body: pr},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}
		stream := RunSSEStream(opened, 64*1024, 5_000, noopSSEDecoder{})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				_, err := stream.Next(t.Context())
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			_, _ = pw.Write([]byte("data: hello\n\n"))
			_ = stream.Close()
			_ = pw.Close()
		}()
		wg.Wait()
		_ = stream.Close()
		cancelReq(nil)
	}
}
