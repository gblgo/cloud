# GBL Cloud

Publish, discover and select service instances using only the Go standard
library. Importing Cloud starts no background work. Applications using GBL
keep their existing `gbl.Run()` entry point.

| Package | Type | Responsibility |
| --- | --- | --- |
| [metadata](./metadata/instance.go) | `Instance` | Describe and validate an advertised endpoint |
| [registry](./registry/registry.go) | `Registry` | Register and deregister an instance |
| [discovery](./discovery/discovery.go) | `Discovery` | Query instances or subscribe to changes |
| [discovery](./discovery/discovery.go) | `Watcher` | Receive full snapshots and close one subscription |
| [loadbalance](./loadbalance/balancer.go) | `Balancer` | Maintain one service's local snapshot and select healthy endpoints |

## Module versions · 模块版本

Cloud and Client target `v0.2.0`. Publish Cloud first, then publish `client/v0.2.0` after Boot is available. See the [module tags](https://github.com/gblgo/examples/tree/main/microservices#planned-module-tags).

Cloud 和 Client 计划发布 `v0.2.0`。先发布 Cloud 根模块，待 Boot 也发布后再发布 `client/v0.2.0`。发布前请使用[本地工作区](https://github.com/gblgo/examples/tree/main/microservices#run-from-sibling-checkouts)。

## Calling a service from GBL

Use the optional [client module](./client/README.md) for `@Client` interfaces.
The CLI generates typed methods from HTTP annotations. Boot loads static
instances from `gbl.cloud.client` when enabled. The Cloud root module keeps
its standard-library-only dependency set.

## Selecting an instance

This standalone example uses two fixed addresses. It prints `9801`, `9802`
and `9801` without opening any network connections.

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/gblgo/cloud/discovery"
    "github.com/gblgo/cloud/loadbalance"
    "github.com/gblgo/cloud/metadata"
)

func main() {
    source, err := discovery.NewStatic(
        metadata.Instance{Name: "users", Address: "127.0.0.1", Port: 9801},
        metadata.Instance{Name: "users", Address: "127.0.0.1", Port: 9802},
    )
    if err != nil {
        log.Fatal(err)
    }
    ctx := context.Background()
    users, err := loadbalance.New(ctx, source, "users", 0)
    if err != nil {
        log.Fatal(err)
    }
    defer func() {
        if err := users.Close(); err != nil {
            log.Print(err)
        }
    }()
    for range 3 {
        instance, err := users.Pick(ctx)
        if err != nil {
            log.Print(err)
            return
        }
        fmt.Println(instance.Port)
    }
}
```

`NewStatic` validates and copies its inputs. The list stays fixed for its
lifetime. For dynamic membership, pass a different `discovery.Discovery`
implementation to `loadbalance.New`.

Create one balancer per service and share it across requests. Initialization
waits for the first snapshot using the supplied context. Each balancer owns
one subscription and a background reader. Call `Close` to cancel that reader
and release the watcher. Each `Pick` consults only local state and returns
an independent copy, including the selected instance's metadata.

The source marks unavailable endpoints with `Unhealthy: true`. Cloud skips
them without probing hosts. Equal weights use round robin in snapshot order.
Different weights use smooth weighted round robin. A zero weight defaults to
one. For example, weights 2 and 1 give the first endpoint two of three picks.

## Discovery outages

The last argument of `loadbalance.New` controls how long a previous snapshot
may be used after a discovery failure. Zero disables this fallback. A quiet,
healthy subscription has no expiration. Repeated errors cannot extend the
deadline. A valid update clears the failure. A closed stream triggers a new
subscription with backoff. Retries apply only to discovery.

| `Status()` count | `Status()` error | Result of `Pick` |
| --- | --- | --- |
| Positive | nil | Healthy instance from the current snapshot |
| Positive | Source error | Healthy instance from the last snapshot during the grace period |
| Zero | nil | `loadbalance.ErrNoInstances` after an empty or all-unhealthy snapshot |
| Zero | Source or validation error | The error, with no instance |
| Zero | `loadbalance.ErrClosed` | The balancer has been closed |

An authoritative empty result immediately clears the cache. An invalid
snapshot, including one containing another service's instances, also stops
selection until a valid update arrives. Already returned instances remain
usable by in-flight requests.

## Publishing an endpoint

A provider adapter can publish an instance when the server is ready. Pass
the configured host and the actual listening port to the registry. A server
that listens on `:0` must wait for the assigned port.

```go
instance := metadata.Instance{
    Name:    "user-service",
    Address: "users.internal",
    Port:    9801,
    Scheme:  "http",
}
if err := instance.Validate(); err != nil {
    return err
}
return provider.Register(ctx, instance)
```

The address is a hostname or a bare IP address. Use `net.JoinHostPort` when
building an authority for IPv6. Wildcard addresses such as `0.0.0.0` and
`::` cannot identify a service endpoint. Validation performs no DNS lookup.

Keep a copy of the instance for deregistration. In a Boot adapter, call
`Register` during `Ready` and `Deregister` during `Stopping`, before HTTP
drains. Repeat deregistration safely even if registration failed partway.
Use `Instance.Clone()` when retaining a caller's metadata.

## Consuming snapshots

A one-time lookup uses `Discovery.GetInstances`. For ongoing updates, call
`Discovery.Watch` directly. The first successful `Next` returns the current
state, avoiding a gap between a separate lookup and subscription.

| Result from lookup or subscription | Meaning |
| --- | --- |
| Nonempty slice and nil error | Replace the previous snapshot |
| Empty or nil slice and nil error | Clear all known instances |
| Source error | No valid update was received |
| `ctx.Err()` from `Next` | Only this wait was canceled or timed out |
| `io.EOF` from `Next` | The subscription has ended |

Snapshots belong to the caller, including all metadata maps. Use a single
reader for each watcher. The setup context bounds `Watch` only. The caller
must call `Close` to release the subscription and unblock a waiting reader.

## Development

Use Go 1.27 or later. Set `GOWORK=off` and run `go vet ./...` from this
directory to check the module in isolation. Run `go test ./...` if you have
the local test files.
