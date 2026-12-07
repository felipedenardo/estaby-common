# estaby-common

Biblioteca Go compartilhada pelos microsserviços do ecossistema Estaby.
Guarda a **infraestrutura** que todo serviço precisa igual (autenticação de
usuário e de serviço, servidor HTTP, respostas de erro, chamada entre
serviços, filas, circuit breaker, transação, cache, métricas, trace), para que cada
serviço só escreva a própria regra de negócio.

**Para ir mais fundo:** [como funciona e por quê](docs/design.md): a cadeia de
uma requisição autenticada, os tokens, as filas e o que cada pacote faz quando
algo falha.

## O que entra aqui

1. **Mecanismo usado igual por dois ou mais serviços:** como falar com outro serviço, autenticar, gravar, ler fila, medir.
2. **Nunca decisão de domínio:** preço, status de negócio, regra de um serviço, texto de tela além das mensagens genéricas, acesso a banco de um domínio, repositório concreto. Duas exceções conscientes: `pkg/money`, para o appointment e o sales calcularem exatamente o mesmo desconto (e o sales e o revenue-sharing repartirem os centavos do mesmo jeito), e o plano no token (`RequireActivePlan`, `RequireModule`), que é contrato do token como as permissões.
3. **Cada pacote se sustenta sozinho e entra com teste.**

## Pacotes

| pacote | o que entrega | explicação |
|---|---|---|
| `pkg/httpserver` | `*http.Server` padrão: request logger, métricas, recovery (nessa ordem, para o panic contar), limite de corpo, security headers, Swagger opcional e `/health` | [servidor HTTP](docs/design.md#servidor-http-e-métricas) |
| `pkg/middleware` | autenticação de usuário (RS256 + revogação), papel, permissão, unidade da rota, plano, cliente da sessão, comprovante de exclusão da conta, token de serviço, limite de corpo, security headers | [autenticação](docs/design.md#autenticação-de-usuário) |
| `pkg/security` | assinatura e validação do token de serviço e do comprovante de exclusão, chaves PEM, revogação no Redis | [token de serviço](docs/design.md#token-de-serviço-chamada-interna) |
| `pkg/routecheck` | **só em teste:** rota com permissão ou papel fica sob `/:establishmentID` com `RequireEstablishmentContext` | [routecheck](docs/design.md#conferência-das-rotas-routecheck) |
| `pkg/servicecall` | chamada a outro serviço: token de serviço, timeout, circuit breaker por destino, `ErrUnavailable` para "fora do ar" | [servicecall](docs/design.md#chamar-outro-serviço-servicecall) |
| `pkg/messaging/consumer` | laço de leitura de uma fila SQS, com espera crescente na falha e confirmações em lote | [filas](docs/design.md#filas-consumidor-outbox-e-profundidade) |
| `pkg/messaging/outbox` | relay do outbox transacional: envia em lote e marca publicados e recusados | [filas](docs/design.md#filas-consumidor-outbox-e-profundidade) |
| `pkg/messaging/queuedepth` | profundidade da fila e da DLQ para os alertas | [filas](docs/design.md#filas-consumidor-outbox-e-profundidade) |
| `pkg/circuitbreaker` | circuit breaker para chamada HTTP síncrona a dependência externa | [circuit breaker](docs/design.md#circuit-breaker) |
| `pkg/persistence` | `UnitOfWork`: transação em `domain`/`application` sem expor GORM (mock em `pkg/persistence/mocks`) | [UnitOfWork](docs/design.md#transação-unitofwork) |
| `pkg/cache` | cache no Redis com chave versionada e invalidação por geração | [cache](docs/design.md#cache-com-invalidação-por-geração) |
| `pkg/redisclient` | cliente Redis a partir das variáveis padrão (`REDIS_*`) | [autenticação](docs/design.md#autenticação-de-usuário) |
| `pkg/metrics` | Prometheus: métricas HTTP, contadores e gauges, medição de jobs, servidor de métricas do worker | [métricas](docs/design.md#servidor-http-e-métricas) |
| `pkg/tracing` | trace entre os serviços (OpenTelemetry): liga o envio, leva o contexto no HTTP, nas mensagens SQS e no outbox (`tracingtest` grava em memória para teste) | [trace](docs/design.md#trace-entre-os-serviços) |
| `pkg/http` · `pkg/response` | respostas padrão (sucesso, paginação, erro), com mensagens em português | [respostas](docs/design.md#respostas-e-erros) |
| `pkg/validation` | validação de payload e validadores BR (`br_document`, `br_phone`, `br_zip`) | [respostas](docs/design.md#respostas-e-erros) |
| `pkg/calendar` | somar meses caindo no mesmo dia, sem transbordar fevereiro; quem decide o dia do ciclo é o serviço dono | — |
| `pkg/money` | arredondamento, desconto (percentual ou valor fixo) e divisão proporcional em centavos que sempre fecha o total | — |
| `pkg/log` | logger `zerolog` padronizado (serviço, ambiente, nível) | — |
| `pkg/base` | modelo e DTO base para entidades GORM (id, timestamps) | — |

## Como usar num serviço

```bash
GOPROXY=direct go get github.com/felipedenardo/estaby-common@latest   # grava a última tag no go.mod
```

```go
srv := httpserver.New(logger, httpserver.Options{
    ServiceName: "meu-servico", Port: "8080", BasePath: "/meu-servico", MaxBodyBytes: 1 << 20,
}, func(api *gin.RouterGroup) {
    auth := middleware.AuthMiddleware(userTokenKey, revocation, revocation)
    tenant := api.Group("/:establishmentID", auth, middleware.RequireEstablishmentContext())
    tenant.GET("/stats", middleware.RequirePermission("dashboard.read"), handler)
})
```

- **O caminho mais curto é copiar o bootstrap de um serviço existente.** A montagem com fx está em `go-fx-wiring.md`, e as regras de uso (servicecall em toda chamada a outro serviço, UnitOfWork, outbox) nas convenções do `estaby-stack` (`.claude/conventions/`).
- **Trace:** `tracing.Setup("<serviço>-api", logger)` no bootstrap da API e do worker, com a função devolvida no desligamento. O resto vem pronto nos pacotes que atravessam a fronteira; o serviço só grava o `trace_parent` no outbox e manda `tracing.SQSAttributes(ctx)` no publisher direto.
- **Em teste:** `persistence.NewNoopUnitOfWork()` roda a transação sem banco, e `routecheck` confere as rotas da unidade.

## Versionamento e release

SemVer por tag Git. Cada serviço fixa uma versão no `go.mod`, nunca a branch.
O `go.work` do `estaby-stack` liga o código local para desenvolvimento, mas
o Docker não usa o workspace: **mudança aqui só chega aos serviços com tag
publicada**.

```bash
git tag -a v0.45.0 -m "..." && git push origin master v0.45.0
../estaby-stack/scripts/bump-common.sh v0.45.0   # sobe a versão em todos os serviços
```

- O script roda `go get` e `go mod tidy` em cada serviço, com `GOPROXY=direct`, porque o proxy público pode levar minutos para ver a tag nova. Num serviço só: `GOPROXY=direct go get github.com/felipedenardo/estaby-common@v0.45.0 && go mod tidy`.
- Mudança no formato de um token vale para todos ao mesmo tempo: os serviços sobem juntos.
- O CI (`.github/workflows/ci.yml`) roda lint, `govulncheck`, testes e build em todo pull request. Os passos estão escritos aqui mesmo, e não no workflow do `estaby-devops`: este repositório é público, e o GitHub só empresta workflow de repositório privado para repositório privado.
