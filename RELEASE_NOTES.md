#### 1.6.0-rc.2 December 29 2026 ####

* Built against [Akka.NET and Akka.Hosting 1.6.0-rc.2](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-rc.2). The stored event and snapshot formats don't change.
* [Make the Hosting options work with dynamic type loading off](https://github.com/petabridge/Akka.Persistence.Azure/pull/589) - The journal, snapshot store and read journal now work with the `Akka.DynamicTypeLoading` switch off, including through the `AzureTableStorageJournalSetup` and `AzureBlobSnapshotSetup` overloads. The journal still doesn't work under Native AOT. With the switch off, query a default journal that has a custom identifier through `akka.persistence.query.journal.azure-table`.
* When you register a second journal through Akka.Hosting, the read journal at `akka.persistence.query.journal.{identifier}` now reads that journal instead of the default one - [#589](https://github.com/petabridge/Akka.Persistence.Azure/pull/589)

**Changes in Akka.NET 1.6.0-rc.2 that affect this plugin:**

* `WithHealthCheck()` on the journal and snapshot store now reports the `unHealthyStatus` you pass, `Degraded` by default, when the plugin is unhealthy. It used to always report `Unhealthy`. Pass `HealthStatus.Unhealthy` to keep the old status. `WithConnectivityCheck()` doesn't change. See [akka.net#9355](https://github.com/akkadotnet/akka.net/pull/9355).
* If two `WithCustomSerializer` calls bind the same event or snapshot type, the last one now wins, and a `SerializationSetup` added with `AddSetup` is no longer dropped. Either can change the serializer used for new data. Check for types bound twice before you upgrade, and keep both serializers registered so existing data stays readable. See [akka.net#9379](https://github.com/akkadotnet/akka.net/pull/9379).

If you're upgrading from 1.5, read the [1.6.0-rc.1 release notes](https://github.com/petabridge/Akka.Persistence.Azure/releases/tag/1.6.0-rc.1) and the [Akka.NET 1.6 upgrade guide](https://github.com/akkadotnet/akka.net/blob/1.6.0-rc.2/GETTING_STARTED_V1.6.md) too.

#### 1.6.0-rc.1 December 27 2026 ####

* Built against [Akka.NET and Akka.Hosting 1.6.0-rc.1](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-rc.1).
* Akka.NET now requires a serializer binding by default when writing events and snapshots. Register a serializer for each persisted type, or use `WithStrictSerialization(false)` in Akka.Hosting or `akka.actor.serialization-settings.allow-unregistered-types = true` in HOCON to keep the JSON fallback. Existing data remains readable.

See the [Akka.NET 1.6 upgrade guide](https://github.com/akkadotnet/akka.net/blob/1.6.0-rc.1/GETTING_STARTED_V1.6.md) for the move to .NET 10 and the cumulative 1.6 changes.

#### 1.6.0-beta10 December 17 2026 ####

* Built against [Akka.NET and Akka.Hosting 1.6.0-beta10](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-beta10) - [#583](https://github.com/petabridge/Akka.Persistence.Azure/pull/583)

Akka.NET 1.6.0-beta10 changes the default `Ask` timeout from infinite to 5 seconds and moves Serialization V2 to MessagePack 4.1.1. See [Akka.NET v1.6 breaking changes](https://github.com/akkadotnet/akka.net/blob/dev/BREAKING_CHANGES_V1.6.md).

NuGet sorts 1.6.0-beta10 below 1.6.0-beta2 through 1.6.0-beta9. Reference this version explicitly: an update to "latest" does not offer it.

No public API or storage format changes.

#### 1.6.0-beta8 November 23 2026 ####

* Built against [Akka.NET and Akka.Hosting 1.6.0-beta8](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-beta8) - [#569](https://github.com/petabridge/Akka.Persistence.Azure/pull/569)
* [Fix `AzureBlobSnapshotStore` listing the snapshots of other persistence ids](https://github.com/petabridge/Akka.Persistence.Azure/pull/575)
* Update the Azure SDK packages - [#568](https://github.com/petabridge/Akka.Persistence.Azure/pull/568)

**Bug Fixes:**

Includes the snapshot listing fix from 1.5.75. The listing for `customer-9` no longer returns the snapshots of `customer-90`, `customer-91` and so on, which could make `LoadAsync` time out when many persistence ids started with the same text. See the [1.5.75 release](https://github.com/petabridge/Akka.Persistence.Azure/releases/tag/1.5.75).

**Dependency changes:**

* `Azure.Storage.Blobs` 12.23.0 to 12.30.1, `Azure.Data.Tables` 12.10.0 to 12.13.0, `Azure.Identity` 1.13.2 to 1.21.0, and `Microsoft.Identity.Client` 4.73.1 to 4.92.0.

No public API or storage format changes.

#### 1.5.75 November 23 2026 ####

* [Fix `AzureBlobSnapshotStore` listing the snapshots of other persistence ids](https://github.com/petabridge/Akka.Persistence.Azure/pull/574)
* [Update Akka.NET and Akka.Hosting v1.5.75](https://github.com/akkadotnet/akka.net/releases/tag/1.5.75) - [#570](https://github.com/petabridge/Akka.Persistence.Azure/pull/570)
* Update the Azure SDK packages - [#570](https://github.com/petabridge/Akka.Persistence.Azure/pull/570)

**Bug Fixes:**

Loading a snapshot could time out when many persistence ids started with the same text. 1.5.71 made `LoadAsync` read every page of the blob listing, and the listing for `customer-9` also returned the snapshots of `customer-90`, `customer-91` and so on. With tens of thousands of such ids, the listing could not finish inside the default 3s `request-timeout`, so recovery failed. `DeleteAsync(persistenceId, criteria)` listed the same extra blobs.

The listing now stops at the end of the persistence id, so `customer-9` no longer lists the snapshots of `customer-90`. Ids that continue with a dash, such as `customer-9-2`, are still listed and then skipped.

No public API or storage format changes. Existing snapshots load as before.

**Dependency changes:**

These raise the minimum versions that users of the packages pick up:

* `Azure.Storage.Blobs` 12.23.0 to 12.30.1, `Azure.Data.Tables` 12.10.0 to 12.13.0, `Azure.Identity` 1.13.2 to 1.21.0, and `Microsoft.Identity.Client` 4.73.1 to 4.92.0.
* Akka.Hosting 1.5.75 raises `OpenTelemetry` from 1.10 to 1.12 and adds `OpenTelemetry.Api` 1.15.3, for users of `Akka.Persistence.Azure.Hosting`.
* The new Azure SDK packages need `Azure.Core` 1.62.0, which brings in `Microsoft.Extensions.Hosting.Abstractions` and `Microsoft.Extensions.Configuration.Abstractions` 10.0.x. On `net6.0` and `net7.0`, the build warns that these packages are not tested with your framework. The warning comes from the Azure SDK and also appears if you reference these Azure packages directly.

The packages still target `netstandard2.0` and `net6.0`. The build and the test suite now run on .NET 10, which does not affect the published packages.

#### 1.6.0-beta3 October 7 2026 ####

* Built against [Akka.NET 1.6.0-beta3](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-beta3) and Akka.Hosting 1.6.0-beta3.

No public API or storage format changes.

#### 1.6.0-beta2 October 6 2026 ####

* Built against [Akka.NET 1.6.0-beta2](https://github.com/akkadotnet/akka.net/releases/tag/1.6.0-beta2) and Akka.Hosting 1.6.0-beta2.
* Both packages now target `net10.0` only, as Akka.NET 1.6 does.

**Breaking changes:**

* `Akka.Persistence.Azure` and `Akka.Persistence.Azure.Hosting` no longer target `netstandard2.0` or `net6.0`. Projects that use them need Akka.NET 1.6 and .NET 10.
* The `System.Linq.Async` package reference is gone. The .NET 10 BCL has its own `System.Linq.AsyncEnumerable`.
* See the [Akka.NET 1.6 breaking changes](https://github.com/akkadotnet/akka.net/blob/dev/BREAKING_CHANGES_V1.6.md) for changes in Akka.NET itself.

No public API or storage format changes. The 1.5.x line continues on the `v1.5` branch.

#### 1.5.71 September 29 2026 ####

* [Fix `AzureBlobSnapshotStore` loading stale or missing snapshots and matching other persistence ids](https://github.com/petabridge/Akka.Persistence.Azure/pull/560)
* [Update Akka.NET v1.5.71](https://github.com/akkadotnet/akka.net/releases/tag/1.5.71)
* [Update Akka.Hosting v1.5.71](https://github.com/akkadotnet/Akka.Hosting/releases/tag/1.5.71) - [#558](https://github.com/petabridge/Akka.Persistence.Azure/pull/558)

**Bug Fixes:**

This release fixes two bugs in `AzureBlobSnapshotStore`, reported by a user.

1. **Loading could return an older snapshot, or none at all.** `LoadAsync` read only the first page of the blob listing. Azure Blob Storage can return an empty or partial first page along with a continuation token, and when that happened the actor recovered as if it had no snapshot, with no error logged. A persistence id with more than 5,000 snapshots also got an older snapshot, since the newest one sits on a later page. Because recovery takes the actor's sequence number from the snapshot when the snapshot is ahead of the journal, a stale or missing snapshot could move the sequence number backwards and cause existing snapshots to be overwritten. `LoadAsync` now reads every page and picks the newest match.
2. **Snapshot operations matched other persistence ids that share the same prefix.** Loading `orders-1` could return the snapshot of `orders-1-2`, and recovery would then skip replaying `orders-1`'s own events that came after its real snapshot. Deleting snapshots for `acct-1` also deleted the snapshots of `acct-10`, `acct-11`, and so on. `LoadAsync` and `DeleteAsync(persistenceId, criteria)` now match only the exact persistence id.

No public API or storage format changes.

**Behavior change:**

`LoadAsync` now reads the full blob listing within the snapshot store's `request-timeout` (default `3s`; `AzureBlobSnapshotOptions.RequestTimeout` in Akka.Hosting). If the listing can't finish in time, loading the snapshot fails and recovery fails with an error, instead of silently recovering without a snapshot. If you keep a very large number of previous blob versions or soft-deleted blobs in your snapshot container, raise `request-timeout` or clean up those old entries.

**Dependency changes:**

Akka.Hosting 1.5.71 raises the minimum versions of some transitive dependencies for users of `Akka.Persistence.Azure.Hosting`:

* `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Configuration.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, and `Microsoft.Extensions.Diagnostics.HealthChecks`: 8.0 to 9.0
* `OpenTelemetry`: 1.9 to 1.10

The test suite also moved to xunit v3; this does not affect the published packages.

#### 1.5.60 February 10 2026 ####

* [Update Akka.NET v1.5.60](https://github.com/akkadotnet/akka.net/releases/tag/1.5.60)
* [Update Akka.Hosting v1.5.60](https://github.com/akkadotnet/Akka.Hosting/releases/tag/1.5.60)

#### 1.5.59 January 26 2026 ####

* [Update Akka.NET v1.5.59](https://github.com/akkadotnet/akka.net/releases/tag/1.5.59)
* [Update Akka.Hosting v1.5.59](https://github.com/akkadotnet/Akka.Hosting/releases/tag/1.5.59)

#### 1.5.55.1 November 17 2025 ####

* [Fix Health Check Permission Requirements](https://github.com/petabridge/Akka.Persistence.Azure/pull/543)

This release addresses permission issues in the connectivity health checks introduced in v1.5.55.

**Bug Fix:**

The connectivity health checks were using `GetPropertiesAsync()` operations that require service-level Azure permissions, causing authentication failures for users whose credentials didn't have these elevated permissions. This was separate from the permissions needed by the journal and snapshot store themselves.

**Solution:**

Changed health checks to use the same operations as the actual persistence plugins:

- **Table Journal**: Now uses `TableServiceClient.QueryAsync()` - matching the journal's `IsTableExist()` method
- **Blob Snapshot Store**: Now uses `BlobContainerClient.ExistsAsync()` - matching the snapshot store's `InitCloudStorage()` method

**Impact:**

Health checks now require only the same permissions as normal journal/snapshot store operations. No additional Azure role assignments are needed, and the checks work whether the table/container exists or not (supporting auto-initialize scenarios).

This change is **fully backward compatible** and requires no code changes from users.

#### 1.5.55.1-beta1 October 31 2025 ####

* [Fix authentication storm issue in connectivity health checks](https://github.com/petabridge/Akka.Persistence.Azure/pull/542)

This is a critical bug fix release that addresses authentication issues in the connectivity health checks introduced in v1.5.55.

**Bug Fix:**

The connectivity health checks were creating new Azure SDK client instances on every health check invocation, causing:
- Authentication storms when using Managed Identity or TokenCredential
- Rate limiting from Azure AD token endpoints
- Intermittent 500 errors in readiness probes
- Unnecessary resource allocation and network traffic

**Solution:**

Both `AzureTableJournalConnectivityCheck` and `AzureBlobSnapshotStoreConnectivityCheck` now cache their Azure SDK clients (`TableServiceClient` and `BlobServiceClient`) as instance fields, matching the pattern used by the actual persistence plugins. Clients are created once during health check construction and reused for all subsequent health check invocations.

This change is **fully backward compatible** and requires no code changes from users. The Azure SDK clients handle token refresh internally, so cached clients remain valid for the lifetime of the health check instance.

**Impact:**

For production environments using readiness probes (especially with multiple replicas), this fix eliminates authentication-related health check failures and significantly reduces authentication overhead.

#### 1.5.55 October 27 2025 ####

* [Update Akka.NET v1.5.55](https://github.com/akkadotnet/akka.net/releases/tag/1.5.55)
