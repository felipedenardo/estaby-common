// Package tracing liga o trace distribuído (OpenTelemetry) dos serviços: o
// caminho de uma chamada pelas APIs, pelas filas e pelos workers, com quanto
// tempo cada parte levou.
//
// O contexto do trace viaja com a chamada: no cabeçalho traceparent das
// chamadas HTTP (o httpserver e o servicecall cuidam disso), no atributo
// traceparent das mensagens SQS (o consumer e o relay do outbox) e na coluna do
// outbox, que guarda o trace de quem gravou o evento até o relay publicá-lo.
package tracing

import (
	"context"
	"os"
	"strings"

	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// instrumentationName é o nome dos spans abertos pelo próprio common (consumer
// e outbox).
const instrumentationName = "github.com/felipedenardo/estaby-common"

// propagator é o formato do contexto que viaja entre os serviços: o
// traceparent do W3C.
var propagator = propagation.TraceContext{}

// Setup liga o envio dos traces do processo, com o nome service ("payment-api",
// "payment-worker"). O destino vem das variáveis padrão do OpenTelemetry:
// OTEL_EXPORTER_OTLP_ENDPOINT (ou OTEL_EXPORTER_OTLP_TRACES_ENDPOINT), OTLP por
// HTTP. Sem elas, nenhum span é gravado e o custo é o de uma chamada vazia. A
// amostragem segue OTEL_TRACES_SAMPLER e OTEL_TRACES_SAMPLER_ARG; o padrão é
// gravar todas as chamadas.
//
// O trace não é condição para o serviço subir: um erro aqui fica no log e o
// processo segue sem trace. A função devolvida esvazia o que ainda está na
// memória e precisa ser chamada no desligamento.
func Setup(service string, logger zerolog.Logger) (shutdown func(context.Context)) {
	otel.SetTextMapPropagator(propagator)
	if !enabled() {
		logger.Info().Msg("Tracing disabled (OTEL_EXPORTER_OTLP_ENDPOINT not set)")
		return func(context.Context) {}
	}

	exporter, err := otlptracehttp.New(context.Background())
	if err != nil {
		logger.Error().Err(err).Msg("Tracing exporter failed; running without tracing")
		return func(context.Context) {}
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(
		attribute.String("service.name", service),
		attribute.String("service.namespace", "estaby"),
	))
	if err != nil {
		logger.Error().Err(err).Msg("Tracing resource failed; running without tracing")
		return func(context.Context) {}
	}

	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(provider)
	// Falha de envio (coletor fora) vai para o log do serviço, sem parar nada.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Warn().Err(err).Msg("Tracing export failed")
	}))
	logger.Info().Str("service", service).Msg("Tracing enabled")

	return func(ctx context.Context) {
		if err := provider.Shutdown(ctx); err != nil {
			logger.Warn().Err(err).Msg("Tracing shutdown failed")
		}
	}
}

func enabled() bool {
	for _, name := range []string{"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT"} {
		if strings.TrimSpace(os.Getenv(name)) != "" {
			return true
		}
	}
	return false
}

// Tracer abre os spans do common.
func Tracer() trace.Tracer {
	return otel.Tracer(instrumentationName)
}

// TraceID é o trace da chamada em ctx, para pôr no log; vazio quando não há.
func TraceID(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// TraceParent é o contexto do trace de ctx no formato do cabeçalho
// traceparent, para guardar junto de um evento do outbox; vazio quando não há
// trace.
func TraceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// WithTraceParent devolve ctx com o trace de traceparent como pai dos spans
// seguintes. traceparent vazio ou inválido devolve ctx como veio.
func WithTraceParent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return propagator.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}
