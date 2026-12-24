// Package docs serves the OpenAPI spec and a docs page at /docs.
package docs

import (
	_ "embed"
	"net/http"
)

//go:embed openapi.yaml
var spec []byte

// The page loads Scalar's API reference viewer from a CDN and points it at our spec.
const page = `<!doctype html>
<html>
<head>
  <title>Tomato dispatch API</title>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
</head>
<body>
  <script id="api-reference" data-url="/docs/openapi.yaml"></script>
  <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
</body>
</html>`

// Handler serves /docs (and /docs/) and /docs/openapi.yaml. It matches full paths: chi's Mount keeps
// r.URL.Path intact, and an http.StripPrefix + ServeMux pair would redirect bare /docs to the site root.
func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/docs", "/docs/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(page))
		case "/docs/openapi.yaml":
			w.Header().Set("Content-Type", "application/yaml")
			_, _ = w.Write(spec)
		default:
			http.NotFound(w, r)
		}
	})
}
