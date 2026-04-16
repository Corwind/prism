package app

import (
	"context"

	"prism/internal/domain"
)

// Processor transforms a TraceBatch in place. Returning an error signals
// that the batch should not be exported.
type Processor interface {
	Process(ctx context.Context, batch *domain.TraceBatch) error
}

// ProcessorFunc adapts a function to the Processor interface.
type ProcessorFunc func(ctx context.Context, batch *domain.TraceBatch) error

func (f ProcessorFunc) Process(ctx context.Context, batch *domain.TraceBatch) error {
	return f(ctx, batch)
}
