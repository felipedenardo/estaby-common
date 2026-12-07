package http

import (
	"context"
	"errors"
	"github.com/felipedenardo/estaby-common/pkg/response"
	"github.com/felipedenardo/estaby-common/pkg/validation"
	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"
	zlog "github.com/rs/zerolog/log"
	"net/http"
)

func RespondCreated(c *gin.Context, data interface{}) {
	c.JSON(http.StatusCreated, response.NewCreated(data))
}

func RespondOK(c *gin.Context, data interface{}) {
	c.JSON(http.StatusOK, response.NewSuccess(data))
}

func RespondUpdated(c *gin.Context, data interface{}) {
	c.JSON(http.StatusOK, response.NewUpdated(data))
}

func RespondDeleted(c *gin.Context) {
	c.JSON(http.StatusOK, response.NewDeleted())
}

func RespondPaged(c *gin.Context, data interface{}, page, perPage int, total int64) {
	c.JSON(http.StatusOK, response.NewPaged(data, page, perPage, total))
}

func RespondValidation(c *gin.Context, errs []response.FieldError) {
	c.JSON(http.StatusBadRequest, response.NewValidationErr(errs))
}

func RespondNotFound(c *gin.Context) {
	c.JSON(http.StatusNotFound, response.NewNotFound())
}

// RespondNoContent responde 204, que por definição não tem corpo.
func RespondNoContent(c *gin.Context) {
	c.Status(http.StatusNoContent)
}

func RespondTimeout(c *gin.Context) {
	c.JSON(http.StatusRequestTimeout, response.NewTimeout())
}

func RespondUnauthorized(c *gin.Context, message string) {
	c.JSON(http.StatusUnauthorized, response.NewErrorCustom(message))
}

func RespondForbidden(c *gin.Context, message string) {
	c.JSON(http.StatusForbidden, response.NewErrorCustom(message))
}

func RespondDomainFail(c *gin.Context, message string) {
	c.JSON(http.StatusBadRequest, response.NewFailCustom(message, nil))
}

func RespondClientCancelled(c *gin.Context) {
	zlog.Info().Msg("Client closed the connection")
	c.JSON(499, response.NewFailCustom(response.MsgCancelled, nil))
}

// RespondInternalError responde 500 com a mensagem genérica e anota o motivo na
// chamada (c.Error): o RequestLogger o escreve na linha de acesso, com o
// serviço, a rota e o status. Quem chamou nunca vê o motivo, que pode trazer
// SQL, nome de tabela ou endereço interno.
func RespondInternalError(c *gin.Context, err error) {
	if err != nil {
		_ = c.Error(err)
	}

	if errors.Is(err, context.DeadlineExceeded) {
		RespondTimeout(c)
		return
	}

	if errors.Is(err, context.Canceled) {
		RespondClientCancelled(c)
		return
	}

	c.JSON(http.StatusInternalServerError, response.NewInternalErr())
}

func RespondBindingError(c *gin.Context, err error) {
	var ve validator.ValidationErrors

	if errors.As(err, &ve) {
		fieldErrors := validation.FromValidationErrors(ve)
		RespondValidation(c, fieldErrors)
		return
	}

	// O texto do parser ("json: cannot unmarshal string into Go struct field
	// ...") descreve o código, não o pedido: vai para o log, e quem chamou
	// recebe só que o corpo não está no formato esperado.
	zlog.Debug().Err(err).Msg("Invalid request body")
	c.JSON(http.StatusBadRequest, response.NewFailCustom(response.MsgInvalidJSON,
		[]response.FieldError{
			response.NewFieldError("body", "formato inválido"),
		},
	))
}

func RespondParamError(c *gin.Context, field, message string) {
	c.JSON(http.StatusBadRequest, response.NewFailCustom(
		response.MsgParamErr,
		[]response.FieldError{
			response.NewFieldError(field, message),
		},
	))
}
