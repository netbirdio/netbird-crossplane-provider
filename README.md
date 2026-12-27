# netbird-crossplane-provider

`netbird-crossplane-provider` is a minimal [Crossplane](https://crossplane.io/) Provider
that is meant to be used as a netbird for implementing new Providers. It comes
with the following features that are meant to be refactored:

- A `ProviderConfig` type that only points to a credentials `Secret`.
- A `MyType` resource type that serves as an example managed resource.
- A managed resource controller that reconciles `MyType` objects and simply
  prints their configuration in its `Observe` method.

## Developing

1. Use this repository as a netbird to create a new one.
1. Run `make submodules` to initialize the "build" Make submodule we use for CI/CD.
1. Rename the provider by running the following command:
```shell
  export provider_name=MyProvider # Camel case, e.g. GitHub
  make provider.prepare provider=${provider_name}
```
4. Add your new type by running the following command:
```shell
  export group=sample # lower case e.g. core, cache, database, storage, etc.
  export type=MyType # Camel casee.g. Bucket, Database, CacheCluster, etc.
  make provider.addtype provider=${provider_name} group=${group} kind=${type}
```
5. Replace the *sample* group with your new group in apis/{provider}.go
5. Replace the *mytype* type with your new type in internal/controller/{provider}.go
5. Replace the default controller and ProviderConfig implementations with your own
5. Run `make reviewable` to run code generation, linters, and tests.
5. Run `make build` to build the provider.

Refer to Crossplane's [CONTRIBUTING.md] file for more information on how the
Crossplane community prefers to work. The [Provider Development][provider-dev]
guide may also be of use.

[CONTRIBUTING.md]: https://github.com/crossplane/crossplane/blob/master/CONTRIBUTING.md
[provider-dev]: https://github.com/crossplane/crossplane/blob/master/contributing/guide-provider-development.md

## Provider flags

### HTTP

These flags control the requests to the NetBird API.

| Flag                       | Env var                  | Default | Description |
|----------------------------|--------------------------|---------|-------------|
| `--http-timeout`           | `HTTP_TIMEOUT`           | `10s`   | Timeout for each attempt of a `GET` or `HEAD` request, and for the OAuth token request. `0` disables it. `POST`, `PUT` and `DELETE` requests are not affected: only the 1-minute reconcile deadline limits them. |
| `--http-max-retries`       | `HTTP_MAX_RETRIES`       | `2`     | Retries after the first attempt. `0` disables retries. |
| `--http-backoff`           | `HTTP_BACKOFF`           | `500ms` | Delay before the first retry. It doubles for each further retry, plus up to half as much again in jitter. |
| `--http-max-backoff`       | `HTTP_MAX_BACKOFF`       | `5s`    | Longest delay between two attempts. |
| `--http-honor-retry-after` | `HTTP_HONOR_RETRY_AFTER` | `true`  | Wait as long as the `Retry-After` header of a 429 response asks, within one reconcile. If that is longer than `--http-max-backoff`, the request is not retried. The delay is not remembered across reconciles, so the next one may contact the API sooner than the server asked. Turn off with `--no-http-honor-retry-after`. |
| `--http-rate-limit`        | `HTTP_RATE_LIMIT`        | `0`     | NetBird API requests per second. `0` means no limit. |
| `--http-rate-burst`        | `HTTP_RATE_BURST`        | `0`     | Requests that may be sent at once before the rate limit applies. `0` means ten times `--http-rate-limit`, at least 1. |

Negative values are rejected.

What is retried depends on whether sending the request again is safe:

| Method                  | 429   | 502, 503, 504 | Timeout or connection error |
|-------------------------|-------|---------------|-----------------------------|
| `GET`, `HEAD`           | retry | retry         | retry                       |
| `POST`, `PUT`, `DELETE` | retry | no retry      | no retry                    |

A 429 means the request was rejected without being processed. After a 5xx
response or a lost connection a write may already have happened, so it is not
sent again; the next reconcile checks what exists first. The OAuth token request
is not retried.

The rate limit is one budget for the whole provider process: all controllers and
all ProviderConfigs share it, even ProviderConfigs that point at different
NetBird servers. Retries count against it; OAuth token requests do not. Time
spent waiting for it counts against the 1-minute reconcile deadline, so a limit
that is too low makes reconciles fail and be retried later.

### Polling

| Flag            | Env var       | Default | Description |
|-----------------|---------------|---------|-------------|
| `--poll-jitter` | `POLL_JITTER` | `10s`   | Maximum random offset added to or subtracted from the `--poll` interval, so drift checks don't run in bursts. `0` disables it. A value that is not smaller than `--poll` is lowered to half of `--poll`; a negative value is rejected. |

## Upgrading

These defaults change how the provider behaves compared to earlier versions:

- NetBird API `GET` and `HEAD` requests time out after 10s per attempt. Before,
  only the 1-minute reconcile deadline limited them.
- Failed NetBird API requests may be retried up to twice (see [HTTP](#http)).
- The poll interval varies by up to 10s in either direction.

To get the previous behaviour, set `--http-timeout=0`, `--http-max-retries=0` and
`--poll-jitter=0`.

## Known limitations

### A setup key or access token value can be lost

NetBird returns the value of a setup key, and the plaintext of an access token,
only in the response to the request that creates it. If NetBird creates one but
the response is lost, for example because the reconcile deadline passes or the
connection drops, the provider finds the key or token by name on the next
reconcile and adopts it. The resource then looks healthy, but its connection
Secret never receives the value.

To recover, delete the key or token in NetBird. The provider then creates a new
one and writes its value to the Secret.
