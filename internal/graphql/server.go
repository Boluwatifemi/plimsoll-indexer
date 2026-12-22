package graphql

import (
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	coderws "github.com/coder/websocket"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/events"
	"github.com/vektah/gqlparser/v2/ast"
)

// NewHandler builds the /graphql HTTP handler. Introspection is only enabled
// outside production, where it would expose the full schema to anyone.
func NewHandler(store Reader, production bool) http.Handler {
	return NewHandlerWithNow(store, production, time.Now)
}

// NewHandlerWithNow is NewHandler with an injectable clock, for tests.
func NewHandlerWithNow(store Reader, production bool, now func() time.Time) http.Handler {
	return newHandler(store, production, now, nil, slog.Default(), nil)
}

func NewHandlerWithEvents(store Reader, production bool, hub *events.Hub, logger *slog.Logger, origins []string) http.Handler {
	return newHandler(store, production, time.Now, hub, logger, origins)
}

func newHandler(store Reader, production bool, now func() time.Time, hub *events.Hub, logger *slog.Logger, origins []string) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	resolver := &Resolver{Store: store, Now: now, Events: hub, Log: logger}
	srv := handler.New(NewExecutableSchema(Config{Resolvers: resolver}))
	srv.AddTransport(transport.Options{})
	acceptOptions := coderws.AcceptOptions{}
	for _, origin := range origins {
		if origin == "*" {
			acceptOptions.InsecureSkipVerify = true
			acceptOptions.OriginPatterns = nil
			break
		}
		if !acceptOptions.InsecureSkipVerify {
			acceptOptions.OriginPatterns = append(acceptOptions.OriginPatterns, strings.TrimRight(origin, "/"))
		}
	}
	srv.AddTransport(transport.Websocket{
		InitTimeout:           10 * time.Second,
		KeepAlivePingInterval: 25 * time.Second,
		Implementation: transport.CoderWebsocketImplementation{
			AcceptOptions: acceptOptions,
		},
	})
	srv.AddTransport(transport.GET{})
	srv.AddTransport(transport.POST{})
	srv.SetQueryCache(lru.New[*ast.QueryDocument](1000))
	if !production {
		srv.Use(extension.Introspection{})
	}
	return srv
}
