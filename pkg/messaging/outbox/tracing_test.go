package outbox

import (
	"context"
	"testing"

	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/felipedenardo/estaby-common/pkg/tracing/tracingtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// O evento publicado continua o trace de quem o gravou: a publicação é um span
// filho dele, e a mensagem leva esse span para quem consome.
func TestDrain_PublicaComOTraceDeQuemGravou(t *testing.T) {
	recorder, provider := tracingtest.Record(t)
	writeCtx, writer := provider.Tracer("teste").Start(context.Background(), "grava a venda")
	writer.End()
	evs := events("a", "sem trace")
	evs[0].TraceParent = tracing.TraceParent(writeCtx)
	store, queue := &fakeStore{pending: evs}, &fakeQueue{}

	_, err := newRelay(store, queue).drain(context.Background())

	require.NoError(t, err)
	spans := recorder.Ended()
	require.Len(t, spans, 3, "a gravação e uma publicação por evento")
	var publish sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Parent().SpanID() == writer.SpanContext().SpanID() {
			publish = span
		}
	}
	require.NotNil(t, publish, "a publicação é filha da gravação")
	assert.Equal(t, "publish fila", publish.Name())
	assert.Equal(t, trace.SpanKindProducer, publish.SpanKind())

	sent := trace.SpanContextFromContext(tracing.FromSQS(context.Background(), queue.attributes["a"]))
	assert.Equal(t, writer.SpanContext().TraceID(), sent.TraceID(), "a mensagem leva o trace")
	assert.Equal(t, publish.SpanContext().SpanID(), sent.SpanID(), "com a publicação como pai de quem consome")
	assert.True(t, trace.SpanContextFromContext(tracing.FromSQS(context.Background(), queue.attributes["sem trace"])).IsValid(),
		"evento sem trace abre um a partir da publicação")
}

// O evento que a fila recusa marca o span da publicação como erro.
func TestDrain_RecusaMarcaOSpanComoErro(t *testing.T) {
	recorder, _ := tracingtest.Record(t)
	store := &fakeStore{pending: events("ruim")}
	queue := &fakeQueue{refuse: map[string]bool{"ruim": true}}

	_, err := newRelay(store, queue).drain(context.Background())

	require.NoError(t, err)
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
}
