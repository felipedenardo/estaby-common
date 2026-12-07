package servicecall

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/felipedenardo/estaby-common/pkg/tracing/tracingtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// A chamada a outro serviço é um span filho de quem chama, e o destino recebe
// o traceparent desse span: o span dele entra no mesmo trace.
func TestDo_LevaOTraceDeQuemChama(t *testing.T) {
	recorder, provider := tracingtest.Record(t)
	var received string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = r.Header.Get("traceparent")
		_, _ = w.Write([]byte(`{"data":{}}`))
	}))
	defer server.Close()
	ctx, caller := provider.Tracer("teste").Start(context.Background(), "quem chama")

	_, _, err := New("catalog", "estaby-a-api", "estaby-b-api", server.URL, newKey(t), time.Second).Do(ctx, http.MethodGet, "/x", nil)
	caller.End()

	require.NoError(t, err)
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	client := spans[0]
	assert.Equal(t, "catalog GET", client.Name())
	assert.Equal(t, trace.SpanKindClient, client.SpanKind())
	assert.Equal(t, caller.SpanContext().SpanID(), client.Parent().SpanID())

	atDestination := trace.SpanContextFromContext(tracing.WithTraceParent(context.Background(), received))
	assert.Equal(t, caller.SpanContext().TraceID(), atDestination.TraceID(), "o destino recebe o mesmo trace")
	assert.Equal(t, client.SpanContext().SpanID(), atDestination.SpanID(), "com o span da chamada como pai")
}
