package httpserver

import (
	"net/http"
	"path"
	"time"

	"github.com/felipedenardo/estaby-common/pkg/metrics"
	"github.com/felipedenardo/estaby-common/pkg/middleware"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
)

// Options configura o servidor HTTP padrão dos serviços Estaby.
type Options struct {
	ServiceName  string
	Port         string
	BasePath     string
	MaxBodyBytes int64
	Swagger      bool
}

// New monta um *http.Server com o stack padrão dos serviços: trace, request
// logger, métricas, recovery, limite de corpo, security headers, swagger
// opcional e endpoint de health. O registro das rotas de negócio fica a cargo do
// callback register, que recebe o grupo /api/v1 já criado — assim cada
// serviço só se preocupa com as próprias rotas e seus middlewares.
func New(logger zerolog.Logger, opts Options, register func(api *gin.RouterGroup)) *http.Server {
	r := gin.New()

	// A ordem importa. O log e as métricas vêm por fora do Recovery: o panic
	// sobe pela pilha de middlewares, e só quem está por fora dele vê o 500 que
	// ele responde. Com o Recovery no topo, o panic não contaria como erro em
	// lugar nenhum. O trace vem antes de todos: abre o span da chamada (filho
	// do traceparent de quem chamou, se veio um), e o log da chamada sai com o
	// trace_id dele.
	healthRoute := path.Join("/", opts.BasePath, "api/v1/health")
	r.Use(
		otelgin.Middleware(opts.ServiceName, otelgin.WithFilter(func(req *http.Request) bool {
			// O scrape e o healthcheck seriam a maioria dos traces de um serviço
			// calmo, sem dizer nada.
			return req.URL.Path != metrics.Path && req.URL.Path != healthRoute
		})),
		middleware.RequestLogger(logger, metrics.Path, healthRoute),
		metrics.HTTPMiddleware(opts.ServiceName),
		middleware.Recovery(),
		middleware.MaxBodyBytes(opts.MaxBodyBytes),
		middleware.SecurityHeaders(),
	)

	// Fora do BasePath de propósito: o Kong roteia por /estaby-<serviço>,
	// então /metrics na raiz não casa com rota nenhuma e fica inalcançável
	// pela borda. O Prometheus raspa pela rede interna, pelo nome do container.
	r.GET(metrics.Path, gin.WrapH(metrics.Handler()))

	basePath := r.Group(opts.BasePath)
	if opts.Swagger {
		basePath.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))
	}

	api := basePath.Group("/api/v1")
	register(api)
	api.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "service": opts.ServiceName})
	})

	return &http.Server{
		Addr:              ":" + opts.Port,
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}
