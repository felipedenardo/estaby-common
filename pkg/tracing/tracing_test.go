package tracing_test

import (
	"context"
	"testing"

	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/felipedenardo/estaby-common/pkg/tracing/tracingtest"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// O trace de quem grava o evento chega a quem consome: pela coluna do outbox e
// pelo atributo da mensagem, ele volta igual.
func TestTraceVaiEVoltaPeloOutboxEPelaFila(t *testing.T) {
	_, provider := tracingtest.Record(t)
	ctx, span := provider.Tracer("teste").Start(context.Background(), "gravação")
	defer span.End()
	want := span.SpanContext()

	fromOutbox := trace.SpanContextFromContext(tracing.WithTraceParent(context.Background(), tracing.TraceParent(ctx)))
	require.Equal(t, want.TraceID(), fromOutbox.TraceID())
	require.Equal(t, want.SpanID(), fromOutbox.SpanID())

	fromQueue := trace.SpanContextFromContext(tracing.FromSQS(context.Background(), tracing.SQSAttributes(ctx)))
	require.Equal(t, want.TraceID(), fromQueue.TraceID())
	require.Equal(t, want.SpanID(), fromQueue.SpanID())

	require.Equal(t, want.TraceID().String(), tracing.TraceID(ctx))
}

// Sem trace, nada viaja: o evento grava vazio e a mensagem sai sem atributo.
func TestSemTraceNadaViaja(t *testing.T) {
	ctx := context.Background()

	require.Empty(t, tracing.TraceParent(ctx))
	require.Empty(t, tracing.SQSAttributes(ctx))
	require.Empty(t, tracing.TraceID(ctx))
	require.False(t, trace.SpanContextFromContext(tracing.WithTraceParent(ctx, "")).IsValid())
	require.False(t, trace.SpanContextFromContext(tracing.WithTraceParent(ctx, "lixo")).IsValid())
	require.False(t, trace.SpanContextFromContext(tracing.FromSQS(ctx, nil)).IsValid())
}

// Sem o endereço do coletor, o processo segue sem trace e sem erro.
func TestSetupSemEnderecoNaoLigaOTrace(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	before := otel.GetTracerProvider()

	shutdown := tracing.Setup("teste-api", zerolog.Nop())
	shutdown(context.Background())

	_, isSDK := otel.GetTracerProvider().(*sdktrace.TracerProvider)
	require.False(t, isSDK)
	require.Equal(t, before, otel.GetTracerProvider())
}
