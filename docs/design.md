# estaby-common: como funciona e por quê

O que cada pacote resolve, como ele se comporta quando algo falha e o contrato
que ele fixa entre os serviços. Para a lista de pacotes, como usar e como
publicar uma versão, ver o [README](../README.md).

- [Pipeline de uma requisição autenticada](#pipeline-de-uma-requisição-autenticada)
- [Autenticação de usuário](#autenticação-de-usuário)
  - [Plano do Estaby: `RequireActivePlan` e `RequireModule`](#plano-do-estaby-requireactiveplan-e-requiremodule)
  - [Exclusão da conta: comprovante nas rotas `/me/forget`](#exclusão-da-conta-comprovante-nas-rotas-meforget)
- [Conferência das rotas: routecheck](#conferência-das-rotas-routecheck)
- [Token de serviço (chamada interna)](#token-de-serviço-chamada-interna)
- [Chamar outro serviço: servicecall](#chamar-outro-serviço-servicecall)
- [Filas: consumidor, outbox e profundidade](#filas-consumidor-outbox-e-profundidade)
- [Circuit breaker](#circuit-breaker)
- [Transação: UnitOfWork](#transação-unitofwork)
- [Cache com invalidação por geração](#cache-com-invalidação-por-geração)
- [Respostas e erros](#respostas-e-erros)
- [Servidor HTTP e métricas](#servidor-http-e-métricas)
- [Trace entre os serviços](#trace-entre-os-serviços)

## Pipeline de uma requisição autenticada

Toda requisição de usuário passa pela mesma cadeia, para que nenhum serviço
monte a autorização do seu jeito.

```mermaid
flowchart LR
    req["requisição"] --> log["request logger"] --> met["métricas"] --> rec["recovery"] --> body["limite de corpo"] --> sec["security headers"]
    sec --> auth["AuthMiddleware<br/>RS256 + revogação"]
    auth --> tenant["RequireEstablishmentContext<br/>establishment do token = da rota"]
    tenant --> perm["RequirePermission / RequireRole"]
    perm --> h["handler do serviço"]
```

Tudo até `security headers` vem do `httpserver.New`; os três de autorização o
serviço monta nas próprias rotas.

- **O log e as métricas vêm por fora do recovery.** O panic sobe pela cadeia, e só quem está por fora do recovery vê o 500 que ele responde: assim o panic conta na taxa de erro e sai no log, com o motivo e a pilha (`stack`).
- **O motivo do erro vai na linha de acesso da chamada.** `RespondInternalError` e o recovery anotam o erro no contexto (`c.Error`), e o request logger escreve `route`, `status` e `error` numa linha só.
- **O `/metrics` e o `/health` que deram certo não vão para o log**: o scrape e o healthcheck seriam a maior parte das linhas de um serviço parado.

## Autenticação de usuário

Cada serviço confere o token sozinho, sem confiar na rede. `AuthMiddleware`
**valida o token de verdade**: assinatura RS256 contra a chave pública do
auth-api, expiração, `typ=access` e a revogação no Redis. O Kong também valida
na borda, mas não é a única barreira: confiar só no gateway amarraria a
segurança à topologia de rede.

```go
publicKey, _ := security.LoadRSAPublicKeyFile(cfg.UserTokenPublicKeyPath)
redisClient, _ := redisclient.New(redisclient.FromEnv())
revocation := security.NewRedisRevocationChecker(redisClient, "meu-servico")

auth := middleware.AuthMiddleware(publicKey, revocation, revocation)

tenant := api.Group("/:establishmentID", auth, middleware.RequireEstablishmentContext())
tenant.GET("/stats", middleware.RequirePermission("dashboard.read"), handler)
```

- **Os três parâmetros são obrigatórios.** A função entra em pânico no boot se algum vier nil. Autorização pela metade precisa ser impossível de montar: com um verificador nulo, deslogar não deslogaria, e nada falharia para avisar.
- **Revogação** (escrita pelo auth-api, lida aqui): blacklist do `jti` (logout de um dispositivo) e `token_version` do usuário (derruba todas as sessões).
- **Redis fora libera a requisição** e soma em `auth_revocation_check_degraded_total`. Cache fora custa segurança temporária, não disponibilidade, e a métrica é o alarme.
- **Versão ausente recusa.** O auth garante a chave `auth:token_version:<id>` a cada token que emite. Com o Redis respondendo e a chave ausente (o auth a apagou por não conseguir publicar uma revogação, o Redis perdeu dados, alguém a apagou), a leitura devolve `security.ErrTokenVersionUnknown` e o middleware responde 401.
- **A sessão volta a passar quando é renovada:** o auth lê a versão do Postgres e regrava a chave. Depois de uma perda do Redis, cada sessão paga uma renovação a mais.
- **`RequireEstablishmentContext`**: o `establishment_id` do token tem que ser o da rota. O admin da plataforma (`*` ou `platform.*`) atua em qualquer unidade.
- **`RequirePermission`** aceita igualdade exata e curingas (`*`, `appointments.*`); **`RequireRole`** é para perfil fixo (`owner`).
- **Leitura do contexto no handler:** `middleware.RequireUserID(c)` (o login: quem age, o profissional), `RequireCustomerID(c)` (o cliente nas rotas "meus agendamentos", "minha assinatura": o cadastro dele na barbearia, claim `customer_id`; sem o claim, vale o `sub`), `RequireEstablishmentID(c)`, `RequireUUIDParam(c, "id")`.

### Plano do Estaby: `RequireActivePlan` e `RequireModule`

O auth-api põe no token de unidade a situação do plano (billing-api):
`plan_status` (`ok`, `blocked`, `no_contract`) e `plan_modules`. O
`AuthMiddleware` guarda os dois no contexto, e as guardas leem dali, **sem
I/O**:

```go
tenant := api.Group("/:establishmentID", auth,
    middleware.RequireEstablishmentContext(), middleware.RequireActivePlan())
stock := tenant.Group("/products", middleware.RequireModule("inventory"))
```

- `RequireActivePlan`: `blocked` responde **402** `{"code": "plan_blocked"}`; `no_contract`, **402** `plan_no_contract`. O cliente final lê "agenda indisponível", sem menção a cobrança.
- `RequireModule(m)`: módulo fora do plano responde **403** `module_not_in_plan`.
- **Passam sempre:** o admin da plataforma, o token **sem** a situação (sem unidade, emitido com o billing fora do ar, ou de unidade que o billing não conhece) e a situação desconhecida. Bloquear por falta de dado derrubaria quem paga.
- O `code` é o que o web usa para mandar a pessoa a "Plano suspenso", "Escolha seu plano" ou "Não incluído no seu plano".

### Exclusão da conta: comprovante nas rotas `/me/forget`

As rotas que apagam o dado da própria pessoa exigem, além da sessão, o
comprovante de que ela confirmou a exclusão no auth (o código mandado ao
celular da conta). Assim
uma sessão roubada ou um clique por engano não apagam nada. O comprovante é um
JWT curto assinado com a chave **privada** do token de usuário, que só o auth
tem, e conferido com a pública que todo serviço já carrega: nenhuma chamada a
mais.

```go
// auth-api, ao confirmar a exclusão (deletion/check): devolve o comprovante
proof, err := security.SignAccountDeletionProof(userTokenPrivateKey, userID)

// cada serviço, na rota /me/forget, depois do AuthMiddleware
api.POST("/me/forget", auth, middleware.RequireAccountDeletionProof(userTokenPublicKey), handler.Forget)
```

- Vai no cabeçalho `X-Account-Deletion` (`middleware.AccountDeletionHeader`), ao lado do `Authorization`.
- **Contrato:** RS256, `typ: "deletion"`, `sub` com o id da pessoa (o login), 10 minutos (`security.AccountDeletionProofTTL`).
- **Recusa com 403** `{"code": "account_deletion_unconfirmed"}` o comprovante ausente, vencido, sem validade, de outra pessoa (`sub` diferente do da sessão), de outro tipo ou assinado com outra chave. Sem sessão no contexto, 401.
- Comprovante e sessão não trocam de lugar: o `AuthMiddleware` só aceita `typ=access`, e o comprovante só `typ=deletion`.
- Chave nula quebra o boot.

## Conferência das rotas: routecheck

O token de conta do dono (sem unidade) carrega as permissões de dono. Quem
barra esse token numa rota de negócio é o `RequireEstablishmentContext` com o
`:establishmentID` da rota; sem o parâmetro, ele deixa passar. `pkg/routecheck`
confere isso em teste, para todas as rotas do serviço de uma vez:

```go
// internal/bootstrap/routes_test.go
var rotasForaDaUnidade = map[string]string{
    "GET /api/v1/admin/rbac/roles": "catálogo dos papéis, igual para todas as unidades",
}

func TestRotaComPermissaoFicaNaUnidade(t *testing.T) {
    var deps apiDeps
    routecheck.FillNilDeps(&deps) // ponteiro e mapa nulos ganham valor vazio
    routecheck.RequireEstablishmentScope(t, func(api *gin.RouterGroup) { registerRoutes(api, deps) },
        routecheck.Options{Exceptions: rotasForaDaUnidade})
}
```

- Monta as rotas em `/api/v1` (`routecheck.BasePath`) num roteador cujo primeiro middleware anota a cadeia de handlers de cada rota e para ali: nenhum handler roda.
- **Toda rota com `RequirePermission` ou `RequireRole`** na cadeia precisa ter `:establishmentID` no caminho **e** `RequireEstablishmentContext` na cadeia. Ficam de fora as da plataforma (`/api/v1/admin/`, ou `Options.PlatformPrefix`) e as exceções, cada uma com o motivo.
- **Também acusa** exceção que não existe mais ou não confere permissão (a lista não envelhece), e nenhuma rota com permissão (a montagem não chegou às rotas).
- `routecheck.Problems(register, opts)` devolve a lista em vez de falhar o teste.
- `FillNilDeps` não preenche interface: o que a montagem exige não nulo (os verificadores do `AuthMiddleware`) o teste passa, ex.: `struct{ security.TokenVersionChecker }{}`.
- O pacote importa `testing`: só entra em `_test.go`.

## Token de serviço (chamada interna)

Rota interna (`/internal/...`) só atende outro serviço do ecossistema, e só os
que ela conhece. Quem chama assina com a própria chave privada; quem recebe
confere com a pública de quem ele confia.

```mermaid
sequenceDiagram
    participant A as serviço chamador
    participant B as serviço chamado
    A->>A: SignServiceToken(chave PRIVADA de A, sub="estaby-a-api", aud="estaby-b-api")<br/>JWT RS256, typ=service, 2 min
    A->>B: GET /internal/... Authorization: Bearer
    B->>B: lê o sub SEM validar ainda
    B->>B: sub está no mapa de confiança? (não = recusa)
    B->>B: valida a assinatura com a chave PÚBLICA de A, exp, typ=service
    B->>B: aud é exatamente "estaby-b-api"? (não = recusa)
    B-->>A: resposta
```

```go
// quem chama (normalmente pelo servicecall, abaixo)
token, _ := security.SignServiceToken(privateKey, "estaby-meu-servico", "estaby-outro-servico")

// quem recebe: o próprio nome e em quem confia
trusted := map[string]*rsa.PublicKey{"estaby-outro-servico": outroPublicKey}
internal := api.Group("/internal", middleware.ServiceTokenMiddleware("estaby-meu-servico", trusted))
```

- Cada serviço tem o seu par de chaves (`make service-keys` no `estaby-stack`).
- Um `sub` fora do mapa é recusado mesmo com assinatura válida contra outra chave. Token de usuário nunca serve no lugar do de serviço (`typ` diferente).
- **Destinatário (`aud`).** O token leva o nome do serviço chamado, e o middleware recusa token sem `aud`, com `aud` de outro serviço ou com mais de um destino ("service token for another service"). Sem isso, quem recebesse uma chamada poderia repetir o token, nos 2 minutos de vida dele, contra outro serviço que confia no mesmo chamador.
- O nome é o mesmo dos dois lados: `estaby-<serviço>-api`. Nome vazio no `ServiceTokenMiddleware` quebra o boot, e token sem `exp` é recusado.
- Quem confia em quem está em `estaby-stack/.claude/conventions/go-service-boundaries.md`.

## Chamar outro serviço: servicecall

O lado de quem chama do token de serviço, com o que toda chamada entre
serviços precisa: token, timeout e circuit breaker que só conta falha de
verdade. Um `Caller` por destino, guardado no client de infra do serviço:

```go
// nome do breaker, quem chama (sub), o destino (aud), endereço, chave, teto
caller := servicecall.New("inventory-api-products", "estaby-purchase-api", "estaby-inventory-api",
    baseURL, privateKey, 3*time.Second)

status, body, err := caller.Do(ctx, http.MethodGet, "/api/v1/internal/"+id+"/products?product_ids=...", nil)
switch {
case errors.Is(err, servicecall.ErrUnavailable): // transporte, timeout, 5xx ou circuito aberto: tentar depois resolve
case err != nil:                                  // quem chamou desistiu (contexto cancelado)
case status != http.StatusOK:                     // 4xx: resposta do destino, quem chamou decide
}
products, err := servicecall.Decode[[]product](body) // lê o "data" do envelope
```

- **Só transporte e 5xx contam como falha** para o circuit breaker. Um 4xx volta como resposta e não abre o circuito.
- **Quem traduz o status** para as sentinelas da porta do domínio (recusa × fora do ar) é o client de infra de cada serviço.
- **O destino (`aud`) é fixo por `Caller`:** um client de infra fala sempre com o mesmo serviço. Nos serviços, o pacote `internal/infra/servicehttp` fixa quem chama e recebe o destino (ver `go-messaging.md` no `estaby-stack`).
- `subject` ou `audience` vazios no `servicecall.New` quebram o boot.

## Filas: consumidor, outbox e profundidade

O mecanismo de fila é igual em todo serviço; cada um escreve só o que fazer
com a mensagem e onde guarda o outbox. Nada aqui chama o banco ou a fila
dentro de um laço.

**Consumidor** (`pkg/messaging/consumer`). O serviço diz o que fazer com as
mensagens; o pacote cuida do resto: espera longa de 20 s, espera crescente
quando receber falha, métricas, e as confirmações em lote (uma chamada apaga
as tratadas, outra adia as que falharam de passagem).

```go
// uma mensagem por vez, cada uma um fato na sua transação (uma venda, uma compra)
c := consumer.NewSingle(client, consumer.Options{
    Name: "sale_events_consumer", QueueURL: url, Enabled: cfg.SaleEventsEnabled(), VisibilityTimeout: 30,
}, func(ctx context.Context, m types.Message) error {
    event, err := parse(m)
    if err != nil {
        return consumer.Permanent(err) // mal formada: segue o tempo normal até a DLQ
    }
    return service.Apply(ctx, event)  // erro aqui adia a próxima entrega
}, logger)

// o lote inteiro de uma vez, quando o tratamento aceita lote (uma transação)
c := consumer.New(client, consumer.Options{Name: "notifications_consumer", MaxMessages: 10, ...}, handleBatch, logger)
```

- **Na falha passageira**, a mensagem fica escondida 30 s, 1 min, 2 min, 4 min, 8 min e depois 15 min a cada entrega. Com 5 entregas, são uns 15 minutos de dependência fora antes da DLQ; com 10, perto de 1h30.
- A recusa marcada com `Permanent` não espera.

**Outbox** (`pkg/messaging/outbox`). O serviço implementa o `Store` do seu
outbox: a leitura dos pendentes e as marcações, todas em lote. O relay lê até
10 eventos, envia num `SendMessageBatch` e grava os desfechos (publicados,
recusados e a tentar de novo), uma escrita cada.

- **Recusa de vez** (corpo acima de 256 KiB, ou entrada recusada com `SenderFault`) vira `FAILED` e sai do caminho dos outros.
- **Fila fora** conta mais uma tentativa, e o relay espera antes da próxima passada.
- **Métricas:** `estaby_outbox_pending_events` e `estaby_outbox_failed_events`, rotuladas por `stream` quando o serviço publica em mais de uma fila.

**Profundidade** (`pkg/messaging/queuedepth`). Lê a fila e a DLQ (descoberta
pelo `RedrivePolicy`) a cada 30 s e alimenta `estaby_sqs_messages{queue,state}`,
que os alertas de fila parada e de mensagem na DLQ usam.

Os pacotes de `pkg/messaging` não são importados por nenhum outro pacote
daqui: se a parte de filas virar um módulo próprio, ela sai sem arrastar o
resto.

## Circuit breaker

Uma dependência fora do ar não pode prender quem chama: depois de algumas
falhas seguidas, o circuito abre e as chamadas falham na hora, até um teste
mostrar que ela voltou.

```mermaid
stateDiagram-v2
    [*] --> fechado
    fechado --> aberto: FailureThreshold falhas seguidas
    aberto --> meio_aberto: depois de Timeout
    meio_aberto --> fechado: a requisição de teste passa
    meio_aberto --> aberto: a requisição de teste falha
```

```go
cb := circuitbreaker.New(circuitbreaker.Settings{
    Name: "sales-agenda", MaxHalfOpenReqs: 1,
    Interval: 60 * time.Second, Timeout: 30 * time.Second, FailureThreshold: 5,
})
result, err := circuitbreaker.Execute(cb, func() (Result, error) { return call(ctx) })
```

- **Um breaker por destino:** um serviço fora do ar não pode abrir o circuito de outro.
- **Conte como falha só transporte e 5xx:** 4xx é resposta legítima.
- Para outro serviço do ecossistema, use o `servicecall`, que já traz um por dentro. O `circuitbreaker` direto é para dependência externa (Asaas, Meta).

## Transação: UnitOfWork

Gravar várias coisas juntas sem que `domain` e `application` conheçam o GORM.
Quem precisa usa `persistence.UnitOfWork`, que injeta a transação no
`context.Context`; o repositório pega a conexão certa com
`persistence.DB(ctx, r.db)`:

```go
return s.uow.Execute(ctx, func(ctx context.Context) error {
    if err := s.repo.Create(ctx, venda); err != nil {
        return err
    }
    return s.outbox.Create(ctx, evento) // mesma transação
})
```

Em teste, `persistence.NewNoopUnitOfWork()` roda a função direto, sem banco, e
`pkg/persistence/mocks` tem o mock gerado da interface.

## Cache com invalidação por geração

`pkg/cache` guarda no Redis respostas caras de montar. Mora **no serviço dono
do dado**: ele sabe quando o dado muda, então invalidar é uma chamada local no
mesmo caminho da escrita.

```go
key := cache.NewKey("establishment", "members").With(establishmentID)
members, err := cache.Resolve(ctx, store, key, 5*time.Minute, func() ([]Member, error) {
    return repo.ListMembers(ctx, establishmentID) // só roda no miss
})
```

- **Geração:** para invalidar um conjunto inteiro de chaves de uma vez, a chave carrega a geração do escopo (`Generation` / `NextGeneration`). Avançar a geração torna todas as chaves antigas inalcançáveis, sem varrer o Redis.
- **Fora do caminho crítico:** o timeout da operação é curto, e estouro é tratado como ausência. O cache nunca atrasa a resposta.
- Quem usa: o establishment-api.

## Respostas e erros

Todo serviço responde no mesmo formato, e toda mensagem de erro é uma **frase
em português pronta para a tela**, sem detalhe técnico. `pkg/http` monta o
corpo padrão `{status, message, data, meta, errors}`:

| helper | status | mensagem |
|---|---|---|
| `RespondInternalError` | 500 (ou 408/499 em timeout/cancelamento) | "Algo deu errado do nosso lado…"; o erro real vai para a linha de acesso da chamada (campo `error`) |
| `RespondNotFound` | 404 | "Não encontrado." |
| `RespondBindingError` | 400 | "Os dados enviados estão em um formato inválido."; o texto do parser JSON vai para o log, não para a resposta |
| `RespondValidation` | 400 | "Confira os dados informados." + erros por campo, em português |
| `RespondDomainFail` | 400 | a frase de domínio que o serviço escolheu |
| middleware de auth | 401 / 403 | "Sua sessão expirou…" / "Você não tem permissão…" |

- Como cada serviço escolhe a frase de domínio: `estaby-stack/.claude/conventions/go-errors.md`.
- Mudar uma das mensagens genéricas é mudança no common, com versão nova.
- `validation.SetupCustomValidator()` registra os validadores BR (`br_document`, `br_phone`, `br_zip`) no engine do Gin. Chame uma vez no bootstrap.

## Servidor HTTP e métricas

O servidor HTTP e o `/metrics` são iguais em todo serviço, para o Prometheus
e o Kong acharem tudo no mesmo lugar.

```go
srv := httpserver.New(logger, httpserver.Options{
    ServiceName: "meu-servico", Port: "8080", BasePath: "/meu-servico",
    MaxBodyBytes: 1 << 20, Swagger: true,
}, func(api *gin.RouterGroup) {
    // rotas do serviço, já dentro de /meu-servico/api/v1
})
```

- `/meu-servico/api/v1/health` e, com `Swagger`, `/meu-servico/swagger/*`.
- `/metrics` fica na raiz, fora do `BasePath`: o Prometheus raspa pela rede interna, e o Kong não roteia.
- **Worker sem HTTP de negócio:** `metrics.NewServer(port)` sobe só o `/metrics`. Laços periódicos medem cada rodada com `metrics.Observe("nome_do_job", fn)` e contam falhas parciais com `metrics.Failure`.

## Trace entre os serviços

O trace mostra o caminho de uma chamada pelos serviços, pelas filas e pelos
workers, com o tempo de cada parte. O `pkg/tracing` liga o envio
(OpenTelemetry, OTLP por HTTP) e leva o contexto de um serviço ao outro; os
pacotes que atravessam a fronteira (`httpserver`, `servicecall`, `consumer`,
`outbox`) já abrem os spans.

```go
// no bootstrap da API e do worker, antes do resto subir
shutdown := tracing.Setup("sales-api", logger)
lc.Append(fx.Hook{OnStop: func(ctx context.Context) error { shutdown(ctx); return nil }})
```

- **Destino e amostragem** vêm das variáveis padrão do OpenTelemetry (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER`). Sem o destino, nada é gravado, e o custo é o de uma chamada vazia.
- **O trace não segura o serviço:** erro ao ligar fica no log e o processo sobe sem trace. O envio é em segundo plano; com o coletor fora, os spans se perdem com um aviso no log.
- **Por onde o contexto viaja:**
  - HTTP: o `httpserver` lê o cabeçalho `traceparent` (W3C) e abre o span da chamada, menos no `/health` e no `/metrics`; o `servicecall` abre o span de saída e manda o cabeçalho.
  - SQS: `tracing.SQSAttributes(ctx)` vira os atributos da mensagem, e o publisher direto do serviço os manda. O `consumer` pede esses atributos no recebimento e abre o span da mensagem como filho de quem publicou. Num lote, o span liga cada mensagem de origem (link) em vez de escolher um pai.
  - Outbox: o repositório grava `tracing.TraceParent(ctx)` na coluna `trace_parent` junto do evento, e o relay abre o span `publish <fila>` com esse pai e manda os atributos. O SQS conta os atributos no limite de 256 KiB, por isso o relay reserva `tracing.SQSAttributeBytes` por mensagem.
- **O log leva o trace:** a linha de cada chamada (`RequestLogger`) e a da mensagem que falhou no `consumer` saem com `trace_id`, e o Grafana abre o trace a partir dela.
- **Em teste:** `tracingtest.Record(t)` grava os spans em memória e devolve o provider de antes no fim do teste.
