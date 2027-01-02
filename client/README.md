# GBL HTTP clients

Declare an interface, annotate each HTTP method and call it through a typed
variable. The GBL CLI generates the implementation in the application's
build overlay. The `github.com/gblgo/cloud/client` module registers with
Boot and uses one shared HTTP transport and one picker per service.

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
    Id   int64  `json:"id"`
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

## Discover instances by service name

Keep the interface, variable and method calls unchanged. Import the
[Nacos adapter](https://github.com/gblgo/cloud-alibaba/tree/main/nacos)
and enable both components. A consumer that does not publish its own
endpoint can omit the application name and use the following settings.

```yaml
gbl:
  cloud:
    client:
      enabled: true
      timeout: 3s
      max-stale: 5s
    nacos:
      server-addr: 127.0.0.1:8848
      discovery:
        enabled: true
        register: false
```

Static instance lists take precedence for the service names they cover.
For other names, the first call opens a subscription shared by concurrent
callers. Nacos uses its SDK cache and selects a healthy instance on each
attempt. A retry can select the same endpoint. Explicit static targets keep
their local round-robin selection. Enable at most one discovery adapter.
With none enabled, supply static instances.
The request timeout includes waiting for discovery. Canceling a caller
does not cancel the shared subscription.

`max-stale` bounds reuse of the previous snapshot from the first observed
discovery failure. It defaults to zero. An explicit empty update stops
routing immediately, including while stale data is allowed.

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

- **Read from `in`.** In applications with hooks, GBL clones inbound headers
  once per matched request before the middleware chain. All calls on the
  request goroutine share that snapshot, including interface dispatch,
  stored functions and calls through dependencies. Treat the map and its
  value slices as read-only. Writing to them can cause a data race.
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

Use matching GBL, CLI and client versions. The CLI leaves the global client
and business function signatures intact. In active, same-module Go files
under the application directory, including helpers without routes, the
build overlay handles native `go` statements and direct calls to
`sync.WaitGroup.Go`, `time.AfterFunc` and `context.AfterFunc`. The child can
use the snapshot after the handler returns. Long-running tasks keep the
snapshot alive. With the OpenTelemetry adapter, a detached trace parent
also travels with the task. Capturing a task drops the live context and
its cancellation signal.

The CLI captures the submitting request for `pool.Submit(task)`, function
queues and direct calls to `ants.Submit` and `errgroup.Group.Go/TryGo`.
It recognizes tasks of type `func()` or `func() error`. A background
submission has no request headers. For custom pools, mark a local
submission function with `@Async` and a dedicated long-lived consumer with
`@Worker` when automatic detection does not cover its loop. See the
[CLI worker pool rules](https://github.com/gblgo/cli#worker-pools).

An identifier sent through a channel or an arbitrary goroutine created inside a
dependency has no implicit handoff. For other callbacks use
`requestscope.Wrap(task)` or `requestscope.WrapErr(task)` from
`github.com/gblgo/gbl/requestscope`. An explicit non-nil `Call.Incoming`
overrides automatic lookup for callers constructing a `Call` directly.

On amd64 and arm64 the standard Go compiler path uses a small assembly
routine to identify the current goroutine. This relies on Go runtime
internals and needs verification with new toolchains. Other architectures
and `-tags=purego` use a slower fallback that parses `runtime.Stack`.

## Binding rules

- Place `@Client("service-name")` above a non-generic interface. Declare one
  uninitialized package variable of its type in the same file. Export the
  variable, methods and referenced types in subpackages. The CLI discovers
  clients in the entry package and its importable non-main subpackages
  in the same module. A server `@Group` prefix applies
  only to local routes.
- A method can take a named `context.Context` as its first parameter.
  The CLI detects it by type, including aliased imports. Each method chooses
  its own signature and returns `error` or `(T, error)`.
- On the handler goroutine, `users.GetUser(id)` inherits the active request
  context, including any deadline derived with `c.WithContext(ctx)`.
  A leading context argument takes precedence. Outside the request,
  detached tasks use a background context unless explicitly supplied one.
  The configured client timeout applies in every case.
- Use `@Get`, `@Post`, `@Put`, `@Patch`, `@Delete`, `@Head` or `@Options`.
  Each whole `{name}` segment matches a parameter by name. Use built-in
  strings, booleans, numbers or `time.Time`. Generated clients encode path
  and query timestamps with `time.RFC3339Nano`, preserving fractional seconds
  and the zone offset. Values are URL-encoded once. Empty segments,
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
  positive. The client does not follow redirects.

### Sending JSON to GBL handlers

The client passes the body to `encoding/json`. Keep matching JSON tags on
shared DTOs. A field named `Name` without a tag encodes as `"Name"`, while
the default GBL input key is `"name"`.

A GBL handler with both a path argument and a body argument expects an
object keyed by the body parameter. Use a matching CLI version and opt in
on that method only. Other methods still send the original JSON value.

```go
type User struct {
    Name string `json:"name"`
}

// @Client("users")
type Users interface {
    // @Post("/users/{id}")
    // @BodyKey("user")
    Save(id int, user User) error
}

var users Users
```

Calling `users.Save(7, User{Name:"Ada"})` sends
`{"user":{"name":"Ada"}}` to `/users/7`. Omit `@BodyKey` when the receiving
endpoint expects the DTO itself. A raw text response can be decoded into
a defined string type or a pointer to it. JSON payloads and custom decoders
retain their normal decoding rules.

## Call policy

The default is one attempt. To opt in, set the following under the client.

```yaml
gbl:
  cloud:
    client:
      retry:
        max-attempts: 2
        backoff: 50ms
```

The cap is 1 to 5 attempts including the first. Discovery, retries and
backoff share one timeout. Cancellation interrupts backoff. Only bodyless
GET, HEAD and OPTIONS requests can retry after a transport failure or
HTTP 502, 503 or 504 without Retry-After. Each attempt selects an instance
and runs request hooks again. POST and decoding failures are never retried.
With Sentinel enabled, an open circuit returns an error matching
`errors.Is(err, client.ErrCircuitOpen)` before any network call.

## Local development before release

Build the CLI from the matching source checkout. Ensure `go env GOWORK`
points to the shared development workspace. Include the application with
`go work use ./path/to/app` from the workspace root. Keep local paths out of
application and library manifests.

Client and Cloud are separate Go modules. Use `client/vX.Y.Z` tags for this
module. When the pinned versions are available, disable workspace mode and
run `go mod tidy`, `go mod verify`, `gbl test ./...` and `gbl build .` in
the application. Review its go.mod and go.sum before committing.
