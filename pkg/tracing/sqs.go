package tracing

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.opentelemetry.io/otel/propagation"
)

// SQSAttributeNames são os atributos de mensagem que levam o trace. O
// consumidor pede só eles no recebimento.
var SQSAttributeNames = []string{"traceparent", "tracestate"}

// SQSAttributeBytes é o quanto os atributos do trace somam no tamanho de uma
// mensagem: o SQS conta nome, tipo e valor de cada atributo no limite de 256
// KiB, junto do corpo.
const SQSAttributeBytes = 128

// SQSAttributes são os atributos de mensagem que levam o trace de ctx para
// quem consome a fila. Sem trace, o mapa vem vazio, e a mensagem sai sem eles.
func SQSAttributes(ctx context.Context) map[string]types.MessageAttributeValue {
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	attrs := make(map[string]types.MessageAttributeValue, len(carrier))
	for key, value := range carrier {
		attrs[key] = types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(value)}
	}
	return attrs
}

// FromSQS devolve ctx com o trace que veio nos atributos da mensagem como pai.
// Mensagem sem trace (publicada antes dele, ou por quem não tem) devolve ctx
// como veio.
func FromSQS(ctx context.Context, attrs map[string]types.MessageAttributeValue) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	carrier := propagation.MapCarrier{}
	for _, name := range SQSAttributeNames {
		if attr, ok := attrs[name]; ok && attr.StringValue != nil {
			carrier[name] = *attr.StringValue
		}
	}
	return propagator.Extract(ctx, carrier)
}
