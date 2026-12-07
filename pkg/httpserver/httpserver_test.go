package httpserver_test

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	httphelpers "github.com/felipedenardo/estaby-common/pkg/http"
	"github.com/felipedenardo/estaby-common/pkg/httpserver"
	"github.com/felipedenardo/estaby-common/pkg/metrics"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newServer(t *testing.T, register func(api *gin.RouterGroup)) (http.Handler, *bytes.Buffer) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	var out bytes.Buffer
	srv := httpserver.New(zerolog.New(&out), httpserver.Options{
		ServiceName: "test-service",
		Port:        "0",
		BasePath:    "/estaby-test",
	}, register)
	return srv.Handler, &out
}

func call(h http.Handler, method, target string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, target, nil))
	return w
}

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	w := call(h, http.MethodGet, metrics.Path)
	require.Equal(t, http.StatusOK, w.Code)
	return w.Body.String()
}

// O panic conta no RED e no log. Recuperado por fora deles, um serviço que
// entrasse em panic em toda chamada apareceria no painel com zero erros.
func TestPanicContaComo500NasMetricasENoLog(t *testing.T) {
	h, out := newServer(t, func(api *gin.RouterGroup) {
		api.GET("/explode", func(c *gin.Context) { panic("nil map") })
	})

	w := call(h, http.MethodGet, "/estaby-test/api/v1/explode")
	require.Equal(t, http.StatusInternalServerError, w.Code)

	assert.Contains(t, scrape(t, h),
		`http_requests_total{method="GET",route="/estaby-test/api/v1/explode",service="test-service",status="500"} 1`,
		"o panic precisa entrar na taxa de erro")

	log := out.String()
	assert.Contains(t, log, `"status":500`, "a linha de acesso do panic precisa sair")
	assert.Contains(t, log, `"level":"error"`)
	assert.Contains(t, log, "nil map", "o motivo do panic precisa estar no log")
	assert.Contains(t, log, `"stack"`, "sem a pilha não se sabe onde quebrou")
}

// O motivo do 500 sai na linha da chamada, com a rota: numa linha à parte, no
// meio do log de todos os serviços, não se saberia de qual chamada ele é.
func TestErroInternoSaiNaLinhaDaChamada(t *testing.T) {
	h, out := newServer(t, func(api *gin.RouterGroup) {
		api.GET("/falha/:id", func(c *gin.Context) {
			httphelpers.RespondInternalError(c, errors.New("pq: connection refused"))
		})
	})

	w := call(h, http.MethodGet, "/estaby-test/api/v1/falha/42")
	require.Equal(t, http.StatusInternalServerError, w.Code)
	assert.NotContains(t, w.Body.String(), "connection refused", "o motivo não vai para quem chamou")

	var line string
	for l := range strings.SplitSeq(out.String(), "\n") {
		if strings.Contains(l, `"status":500`) {
			line = l
		}
	}
	require.NotEmpty(t, line, "a linha de acesso do 500 precisa sair")
	assert.Contains(t, line, `"level":"error"`)
	assert.Contains(t, line, `"route":"/estaby-test/api/v1/falha/:id"`)
	assert.Contains(t, line, "pq: connection refused", "o motivo vai na mesma linha da chamada")
}

// O scrape do Prometheus (15 s) e o healthcheck do Docker (10 s) seriam a maior
// parte do log de um serviço parado: ~14 mil linhas por dia, juntos.
func TestMetricasEHealthNaoVaoParaOLog(t *testing.T) {
	h, out := newServer(t, func(api *gin.RouterGroup) {})

	call(h, http.MethodGet, metrics.Path)
	call(h, http.MethodGet, "/estaby-test/api/v1/health")

	assert.Empty(t, out.String())
}
