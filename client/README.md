# GBL HTTP clients

Declare an interface, annotate each HTTP method and call it through a typed
variable. The GBL CLI generates the implementation in the application's
build overlay. The `github.com/gblgo/cloud/client` module registers with
Boot and uses one shared HTTP transport and one balancer per service.

## Example

Save the following as `main.go`. Keep the component import in the source so
`go mod tidy` sees it even when the generated overlay is absent.

```go
package main

import (
    "context"
    "net/http"

    _ "github.com/gblgo/cloud/client"
    "github.com/gblgo/gbl"
)

type User struct {
    ID   int64  `json:"id"`
    Name string `json:"name"`
}

// @Client("user-service")
type UserClient interface {
    // @Get("/users/{id}")
    GetUser(id int64) (*User, error)

    // @Post("/users")
    CreateUser(ctx context.Context, user User) (*User, error)

    // @Delete("/users/{id}")
    DeleteUser(id int64) error
}

var users UserClient

// @Get("/lookup/{id}")
func lookup(c *gbl.Context, id int64) *User {
    user, err := users.GetUser(id)
    if err != nil {
        c.AbortWithStatusString(http.StatusBadGateway, "user service unavailable")
    }
    return user
}

func main() { gbl.Run() }
```

Put `application.yaml` in the working directory. This example expects a
service returning JSON on port 9802. Add more instances with the same name
to enable load balancing.

```yaml
gbl:
  server:
    port: 9801
  cloud:
    client:
      enabled: true
      timeout: 3s
      instances:
        - name: user-service
          address: 127.0.0.1
          port: 9802
```

Use `gbl run` from the main package and request `/lookup/42`. The generated
method sends `GET /users/42` to a healthy instance of `user-service`.
Use `gbl build .` and `gbl test ./...` for the same generation step.
Plain Go commands omit the overlay and leave the variable unset. Run
integration tests that need generated clients from the main package.
Subpackage unit tests can assign a fake to their interface variable.

## Prepare outgoing requests

Change the example's blank import to `"github.com/gblgo/cloud/client"`.
Add a package function in a scanned file. The CLI wires it to the generated
clients. Keep `main` and calls such as `users.GetUser(id)` unchanged.

```go
// @BeforeRequest
func beforeRequest(in http.Header, req *client.Request) error {
    if gray := in.Get("X-Gray"); gray == "beta" || gray == "stable" {
        req.Header.Set("X-Gray", gray)
    }
    if trace := in.Get("X-Trace-Id"); trace != "" {
        req.Header.Set("X-Trace-Id", trace)
    }
    return nil
}
```

- **Read from `in`.** GBL clones the inbound headers once when a participating
  handler starts. All calls from that handler share the snapshot, even when
  a goroutine sends its request after the handler returns. Treat the map
  and its value slices as read-only. Writing to them can cause a data race.
- **Write to `req.Header`.** Each outbound request has its own headers.
  The hook receives the selected instance's HTTP request with any explicit
  headers and JSON content type already set. Use `req.Service` for the logical
  service name. Only forward fields you trust. A routing label reaches the
  selected service without changing instance selection.
- **Scope and order.** Use `@BeforeRequest("user-service")` for a single
  service. Global hooks run first. Within each group, hooks in main run first,
  then subpackages in import path order, then file and declaration order
  within each package. Export hooks in subpackages. Returning an error skips
  subsequent hooks and stops the HTTP send.
- **Background calls.** Without an associated handler, hooks still run with
  `in == nil`. Reading `in.Get(key)` returns an empty string. Optional
  `context.Context` parameters control deadlines and cancellation separately.

Use matching GBL, CLI and client versions. The CLI carries the snapshot
through directly resolved functions and concrete methods in active Go files
under the application directory, including helpers outside `@Scan`.
Dynamic dispatch, stored function values and calls through external code
may break this association. The build overlay leaves source files unchanged.

## Binding rules

- Place `@Client("service-name")` above a non-generic interface. Declare one
  uninitialized package variable of its type in the same file. Export the
  variable, methods and referenced types in subpackages. Include the file
  in `@Scan` if discovery is restricted. A server `@Group` prefix applies
  only to local routes.
- A method can take a named `context.Context` as its first parameter.
  The CLI detects it by type, including aliased imports. Each method chooses
  its own signature and returns `error` or `(T, error)`.
- With `users.GetUser(id)` the CLI supplies `context.Background()`. The
  configured client timeout still applies. Caller cancellation and deadlines
  do not propagate. With `users.CreateUser(c.Context(), user)` a disconnect
  cancels the outgoing request and an earlier caller deadline wins. The
  context stays local and never enters the request payload.
- Use `@Get`, `@Post`, `@Put`, `@Patch`, `@Delete`, `@Head` or `@Options`.
  Each whole `{name}` segment matches a parameter by name. Use built-in
  strings, booleans or numbers. Values are URL-encoded once. Empty segments,
  dot segments, slashes and backslashes in parameter values are rejected.
- A `net/http.Header` parameter supplies explicit headers. A `net/url.Values`
  parameter supplies the query, including repeated keys. With POST, PUT or
  PATCH, a single remaining argument is the JSON body. With other verbs,
  remaining scalar arguments form the query by name and cannot be combined
  with `url.Values`.
- Use named data types, pointers, slices, maps or instantiated generic types.
  Use an explicit import alias if a package's name differs from the last
  segment of its import path.
- Successful typed calls decode JSON up to 8 MiB. A `[]byte` result receives
  the raw payload. A `string` receives raw text unless the media type is
  `application/json`. An empty success returns the zero value. An error-only
  method discards the response body. A non-2xx response returns
  `*client.StatusError` with the service name and status code.
- An omitted or disabled component creates no clients. Calls outside its
  lifetime return an error. The timeout defaults to 10 seconds and must be
  positive. This version uses static HTTP or HTTPS instances. The client
  does not follow redirects or implement application-level retries.

## Local development before release

Use the CLI built from the matching source checkout. For an application in
a sibling directory of `cli`, `cloud` and `gbl`, run the following in the
application directory after `go mod init` and saving the example.

```sh
go mod edit -replace github.com/gblgo/gbl=../gbl
go mod edit -replace github.com/gblgo/gbl/boot=../gbl/boot
go mod edit -replace github.com/gblgo/cloud=../cloud
go mod edit -replace github.com/gblgo/cloud/client=../cloud/client
go mod tidy
```

These replacements belong to the application's main module while the
matching tags are pending. A dependency's own local replacements do not
propagate to the application.
