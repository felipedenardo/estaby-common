package middleware

import (
	"fmt"
	"net/http"
	"runtime/debug"

	"github.com/felipedenardo/estaby-common/pkg/response"
	"github.com/gin-gonic/gin"
)

// panicStackKey guarda no contexto a pilha do panic recuperado, para o
// RequestLogger escrever na linha de acesso da chamada.
const panicStackKey = "estaby.panic_stack"

// Recovery responde 500 quando um handler entra em panic e anota o motivo e a
// pilha na chamada. Precisa vir DEPOIS do RequestLogger e das métricas: o
// panic sobe pela pilha de middlewares, e quem estiver por fora do Recovery
// não chega a ver a resposta: a pessoa receberia 500 e nem a taxa de erro nem
// o log contariam.
//
// A conexão que caiu no meio da resposta (broken pipe) o gin trata antes de
// chegar aqui: não há a quem responder, e não é defeito do código.
func Recovery() gin.HandlerFunc {
	return gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered any) {
		c.Set(panicStackKey, string(debug.Stack()))
		_ = c.Error(fmt.Errorf("panic: %v", recovered))
		c.AbortWithStatusJSON(http.StatusInternalServerError, response.NewInternalErr())
	})
}
