package p2p

import (
	"net/http"

	indexus "github.com/indexus/go-indexus-core/indexus"
	"github.com/rs/cors"
)

// Browser SDKs (axios arraybuffer /sets) preflight with Accept besides
// Authorization. A narrow AllowedHeaders list makes rs/cors omit ACAO on
// OPTIONS, which Chrome reports as "blocked by CORS". Credentials cannot
// be true with AllowedOrigins "*" — Bearer auth does not need cookies.
// Ingress hint response headers must be exposed or axios cannot read them.
var corsPolicy = cors.New(cors.Options{
	AllowedOrigins:   []string{"*"},
	AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
	AllowedHeaders:   []string{"*"},
	ExposedHeaders:   []string{"X-Indexus-Ingress-Name", "X-Indexus-Ingress-IP", "X-Indexus-Ingress-Port", indexus.HeaderDecodedBytes, indexus.HeaderSHA256, indexus.HeaderStoredEncoding, "Content-Length", "Server-Timing"},
	AllowCredentials: false,
})

func withCORS(h http.Handler) http.Handler { return corsPolicy.Handler(h) }
