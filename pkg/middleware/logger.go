package middleware

import (
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/felipedenardo/estaby-common/pkg/tracing"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
)

// sensitiveName é o nome de parâmetro (da consulta ou da rota) cujo valor não
// vai para o log: o token de verificação do webhook da Meta
// (hub.verify_token), o do link de ativação e o do convite (/:token), o
// código do OAuth. O log sai do serviço (CloudWatch, Grafana) e é lido por
// quem não deveria ter esses valores.
var sensitiveName = regexp.MustCompile(`(?i)(token|secret|password|senha|code|key|signature|ticket)`)

const redacted = "<oculto>"

// RequestLogger escreve uma linha por chamada: método, rota, status, tempo, o
// trace_id e, quando houve, o motivo do erro (c.Error, anotado pelo
// RespondInternalError e pelo Recovery) e a pilha do panic. O motivo vai na
// mesma linha da chamada: numa linha à parte, no meio do log de todos os
// serviços, não se saberia de qual chamada ele é.
//
// quietRoutes são rotas (o template, como em c.FullPath) cuja chamada que deu
// certo não vai para o log: o scrape do Prometheus e o healthcheck do Docker
// seriam a maior parte do log de um serviço parado. Se uma delas falhar, a
// linha sai como qualquer outra.
func RequestLogger(logger zerolog.Logger, quietRoutes ...string) gin.HandlerFunc {
	quiet := make(map[string]struct{}, len(quietRoutes))
	for _, route := range quietRoutes {
		quiet[route] = struct{}{}
	}

	return func(c *gin.Context) {
		start := time.Now()

		c.Next()

		statusCode := c.Writer.Status()
		route := c.FullPath()
		if _, ok := quiet[route]; ok && statusCode < http.StatusBadRequest {
			return
		}

		entry := logger.Info()
		if statusCode >= 400 && statusCode < 500 {
			entry = logger.Warn()
		} else if statusCode >= 500 {
			entry = logger.Error()
		}

		entry = entry.
			Str("method", c.Request.Method).
			Str("path", loggedPath(c)).
			Int("status", statusCode).
			Dur("latency", time.Since(start)).
			Str("ip", c.ClientIP()).
			Str("user_agent", c.Request.UserAgent())

		// Template da rota ("/customers/:id"): é por ele que se filtra o log de
		// um endpoint, igual às métricas. Vazio quando nenhuma rota casou.
		if route != "" {
			entry = entry.Str("route", route)
		}
		if len(c.Errors) > 0 {
			entry = entry.Str("error", strings.Join(c.Errors.Errors(), "; "))
		}
		if stack, ok := c.Get(panicStackKey); ok {
			entry = entry.Interface("stack", stack)
		}
		// O trace da chamada: no Grafana, a linha leva ao caminho inteiro dela
		// pelos serviços.
		if traceID := tracing.TraceID(c.Request.Context()); traceID != "" {
			entry = entry.Str("trace_id", traceID)
		}

		entry.Msg("HTTP Request")
	}
}

// loggedPath é o endereço da chamada sem os segredos: o valor de parâmetro de
// rota com nome sensível vira <oculto> no caminho, e o de consulta também.
func loggedPath(c *gin.Context) string {
	path := c.Request.URL.Path
	for _, param := range c.Params {
		if param.Value != "" && sensitiveName.MatchString(param.Key) {
			path = strings.Replace(path, param.Value, redacted, 1)
		}
	}
	if raw := c.Request.URL.RawQuery; raw != "" {
		path += "?" + redactQuery(raw)
	}
	return path
}

// redactQuery remonta a consulta com os valores sensíveis escondidos. A
// consulta que não se lê sai inteira escondida: melhor perder o detalhe do
// que gravar o segredo que estava nela.
func redactQuery(raw string) string {
	values, err := url.ParseQuery(raw)
	if err != nil {
		return redacted
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(values))
	for _, key := range keys {
		for _, value := range values[key] {
			if sensitiveName.MatchString(key) {
				value = redacted
			} else {
				value = url.QueryEscape(value)
			}
			parts = append(parts, url.QueryEscape(key)+"="+value)
		}
	}
	return strings.Join(parts, "&")
}
