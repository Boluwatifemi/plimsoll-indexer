package worker

import (
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func finishWorkerSpan(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "worker operation failed")
	}
	span.End()
}
