package httpserver_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/felipedenardo/estaby-common/pkg/metrics"
	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/felipedenardo/estaby-common/pkg/tracing/tracingtest"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// A chamada que chega com o traceparent de outro serviço continua o trace
// dele, e a linha do log sai com o trace_id, que leva do log ao trace.
func TestChamadaContinuaOTraceDeQuemChamouELogaOTraceID(t *testing.T) {
	recorder, provider := tracingtest.Record(t)
	h, out := newServer(t, func(api *gin.RouterGroup) {
		api.GET("/customers/:id", func(c *gin.Context) { c.Status(http.StatusOK) })
	})
	callerCtx, caller := provider.Tracer("teste").Start(context.Background(), "quem chama")
	caller.End()

	req := httptest.NewRequest(http.MethodGet, "/estaby-test/api/v1/customers/42", nil)
	req.Header.Set("traceparent", tracing.TraceParent(callerCtx))
	h.ServeHTTP(httptest.NewRecorder(), req)

	spans := recorder.Ended()
	require.Len(t, spans, 2, "o span de quem chama e o da chamada")
	server := spans[1]
	assert.Equal(t, caller.SpanContext().TraceID(), server.SpanContext().TraceID(), "o mesmo trace")
	assert.Equal(t, caller.SpanContext().SpanID(), server.Parent().SpanID(), "filho de quem chamou")
	assert.Equal(t, trace.SpanKindServer, server.SpanKind())
	assert.Contains(t, server.Name(), "/estaby-test/api/v1/customers/:id", "o nome é a rota, não o endereço")

	assert.Contains(t, out.String(), `"trace_id":"`+caller.SpanContext().TraceID().String()+`"`)
}

// O 500 marca o span como erro, com o motivo anotado na chamada.
func TestErroInternoMarcaOSpanComoErro(t *testing.T) {
	recorder, _ := tracingtest.Record(t)
	h, _ := newServer(t, func(api *gin.RouterGroup) {
		api.GET("/explode", func(c *gin.Context) { panic("nil map") })
	})

	call(h, http.MethodGet, "/estaby-test/api/v1/explode")

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
	assert.Contains(t, spans[0].Status().Description, "panic: nil map")
}

// O scrape e o healthcheck não viram trace: seriam a maior parte deles num
// serviço calmo.
func TestMetricasEHealthNaoViramTrace(t *testing.T) {
	recorder, _ := tracingtest.Record(t)
	h, _ := newServer(t, func(*gin.RouterGroup) {})

	call(h, http.MethodGet, metrics.Path)
	call(h, http.MethodGet, "/estaby-test/api/v1/health")

	assert.Empty(t, recorder.Ended())
}
