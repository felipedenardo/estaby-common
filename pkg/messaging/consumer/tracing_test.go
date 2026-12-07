package consumer

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/felipedenardo/estaby-common/pkg/tracing/tracingtest"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// A mensagem que chega sozinha continua o trace de quem a publicou, e o
// handler recebe o span no ctx: o que ele chamar entra no mesmo trace.
func TestNewSingle_ContinuaOTraceDeQuemPublicou(t *testing.T) {
	recorder, provider := tracingtest.Record(t)
	publishCtx, publisher := provider.Tracer("teste").Start(context.Background(), "publica")
	publisher.End()
	msg := message("m1", 1)
	msg.MessageAttributes = tracing.SQSAttributes(publishCtx)

	var inHandler trace.SpanContext
	queue := newFakeQueue([]types.Message{msg})
	run(t, NewSingle(queue, options(), func(ctx context.Context, _ types.Message) error {
		inHandler = trace.SpanContextFromContext(ctx)
		return nil
	}, zerolog.Nop()), queue)

	require.Equal(t, tracing.SQSAttributeNames, queue.received[0].MessageAttributeNames, "o recebimento pede os atributos do trace")
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	consumed := spans[1]
	assert.Equal(t, "test_consumer", consumed.Name())
	assert.Equal(t, trace.SpanKindConsumer, consumed.SpanKind())
	assert.Equal(t, publisher.SpanContext().TraceID(), consumed.SpanContext().TraceID(), "o mesmo trace")
	assert.Equal(t, publisher.SpanContext().SpanID(), consumed.Parent().SpanID(), "filho de quem publicou")
	assert.Equal(t, consumed.SpanContext().SpanID(), inHandler.SpanID(), "o handler recebe o span")
}

// Num lote, cada mensagem pode vir de um trace: o span aponta para todos.
func TestNew_LoteApontaParaOTraceDeCadaMensagem(t *testing.T) {
	recorder, provider := tracingtest.Record(t)
	var batch []types.Message
	var publishers []trace.SpanContext
	for _, handle := range []string{"m1", "m2"} {
		ctx, span := provider.Tracer("teste").Start(context.Background(), "publica "+handle)
		span.End()
		publishers = append(publishers, span.SpanContext())
		msg := message(handle, 1)
		msg.MessageAttributes = tracing.SQSAttributes(ctx)
		batch = append(batch, msg)
	}

	queue := newFakeQueue(batch)
	run(t, New(queue, options(), func(_ context.Context, messages []types.Message) []error {
		return make([]error, len(messages))
	}, zerolog.Nop()), queue)

	spans := recorder.Ended()
	require.Len(t, spans, 3)
	links := spans[2].Links()
	require.Len(t, links, 2)
	assert.Equal(t, publishers[0].TraceID(), links[0].SpanContext.TraceID())
	assert.Equal(t, publishers[1].TraceID(), links[1].SpanContext.TraceID())
	assert.False(t, spans[2].Parent().IsValid(), "o lote não é filho de nenhum")
}

// A mensagem que falha marca o span como erro.
func TestNewSingle_FalhaMarcaOSpanComoErro(t *testing.T) {
	recorder, _ := tracingtest.Record(t)
	queue := newFakeQueue([]types.Message{message("m1", 1)})

	run(t, NewSingle(queue, options(), func(context.Context, types.Message) error {
		return errors.New("banco fora")
	}, zerolog.Nop()), queue)

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
	assert.Equal(t, "banco fora", spans[0].Status().Description)
}
