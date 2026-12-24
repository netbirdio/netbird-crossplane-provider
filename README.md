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

| Flag             | Env var        | Default | Description |
|------------------|----------------|---------|-------------|
| `--http-timeout` | `HTTP_TIMEOUT` | `10s`   | Timeout for NetBird API `GET` and `HEAD` requests and for the OAuth token request. `0` disables it; a negative value is rejected. `POST`, `PUT` and `DELETE` requests to the NetBird API are not affected: only the 1-minute reconcile deadline limits them. |

### Polling

| Flag            | Env var       | Default | Description |
|-----------------|---------------|---------|-------------|
| `--poll-jitter` | `POLL_JITTER` | `10s`   | Maximum random offset added to or subtracted from the `--poll` interval, so drift checks don't run in bursts. `0` disables it. A value that is not smaller than `--poll` is lowered to half of `--poll`; a negative value is rejected. |
