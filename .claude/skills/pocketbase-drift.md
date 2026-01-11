# pocketbase_drift Agent Skill

## Package Overview

**pocketbase_drift** is an offline-first Flutter client library for PocketBase that uses Drift (Dart ORM) as its local SQLite layer. It extends the official PocketBase Dart SDK to enable seamless offline functionality.

**Key capabilities:**
- Complete offline CRUD operations with automatic sync
- Queue pending changes and retry when connectivity returns
- Reactive data streams via Drift for real-time UI updates
- Local caching of records, API responses, and file blobs

## Core Architecture

### Entry Points

| File | Purpose |
|------|---------|
| `lib/pocketbase_drift.dart` | Main library exports |
| `lib/src/pocketbase/pocketbase.dart` | `$PocketBase` - Extended client class |
| `lib/src/pocketbase/services/records.dart` | `$RecordService` - Offline-aware CRUD |
| `lib/src/pocketbase/services/service.dart` | `ServiceMixin` + `RequestPolicy` enum |
| `lib/src/database/database.dart` | Drift database with 3 tables |

### Database Schema (3 tables)

```dart
// Services - Stores cached records as JSON with metadata
// Fields: id, service, data (JSON), created, updated

// BlobFiles - Caches file blobs for offline access
// Fields: recordId, filename, bytes, cachedAt

// CachedResponses - Caches API responses by request hash
// Fields: hash, response, cachedAt
```

## RequestPolicy - The Core Abstraction

Every read/write operation accepts a `RequestPolicy` parameter that controls data flow:

```dart
enum RequestPolicy {
  cacheOnly,      // Local only, never contacts server
  networkOnly,    // Server only, never uses cache
  cacheFirst,     // Return cache immediately, update in background
  networkFirst,   // Try server first, fallback to cache
  cacheAndNetwork // Try server, fallback to cache (DEFAULT)
}
```

### READ Operations Behavior

| Policy | Behavior |
|--------|----------|
| `cacheOnly` | Read from local DB only. Throws if not found. |
| `networkOnly` | Fetch from server only. Throws if offline/fails. |
| `cacheFirst` | Return cache immediately, fire-and-forget network update in background. |
| `networkFirst` | Try network → update cache → return. On failure, fallback to cache. |
| `cacheAndNetwork` | **Same as networkFirst for reads.** |

### WRITE Operations Behavior

| Policy | Behavior |
|--------|----------|
| `cacheOnly` | Write to cache with `noSync=true`. Never syncs to server. |
| `networkOnly` | Write to server only. Throws if offline/fails. |
| `cacheFirst` | Write to cache first (synced=false), try server in background. |
| `networkFirst` | Write to server first. On success, update cache. No fallback. |
| `cacheAndNetwork` | Try server → on success: cache with synced=true. On failure: cache with synced=false for later retry. |

## Sync Metadata Flags

Records in the local database have hidden metadata flags:

| Flag | Purpose |
|------|---------|
| `synced` | `true` if record matches server state, `false` if pending sync |
| `isNew` | `true` if record was created offline (needs server-side create) |
| `deleted` | `true` if marked for deletion but not yet synced |
| `noSync` | `true` if record should never sync (local-only, cacheOnly policy) |

### Querying Pending Records

```dart
// Get all records pending sync for a collection
final pending = await client.collection('posts').pending().get();

// Pending = synced=false AND noSync=false
```

## Critical Gotcha: Server Deletions Don't Auto-Sync

### The Problem

When fetching lists with `cacheAndNetwork`, the library uses `mergeLocal()` which **only adds/updates records - it never removes them**.

```dart
// Server has: [A, B, C]  (D was deleted on server)
// Client cache: [A, B, C, D]
// After getList() with cacheAndNetwork:
// Client cache: [A, B, C, D]  ← D is still there!
```

**`mergeLocal()` compares timestamps and writes newer records, but never deletes missing ones.**

### When Deletions DO Sync

| Scenario | Mechanism |
|----------|-----------|
| Realtime subscriptions | `subscribe('*', ...)` receives delete events |
| Connectivity restored | `_retrySyncForAllServices()` runs reconciliation |
| Manual reconciliation | Call `reconcileWithServer()` explicitly |

### The Solution: Reconciliation

```dart
// Manually trigger reconciliation for a collection
await client.collection('posts').reconcileWithServer();

// This:
// 1. Fetches ALL records from server
// 2. Compares with ALL local records
// 3. Removes local records not on server (if synced=true, not deleted, not new)
// 4. Updates cache with fresh server data
```

### Automatic Reconciliation

Reconciliation runs automatically in `_retrySyncForAllServices()` when:
1. Connectivity is restored (device comes back online)
2. App resumes from background (if online)

The sync is two-phase:
- **Phase 1**: Push local pending changes to server (`retryLocal()`)
- **Phase 2**: Pull server state and remove stale records (`reconcileWithServer()`)

## Realtime Subscriptions

Subscriptions automatically sync the local cache:

```dart
// Subscribe to all changes in a collection
await client.collection('posts').subscribe('*', (event) {
  // event.action: 'create', 'update', 'delete'
  // event.record: the affected record
});

// The library automatically updates local DB on events:
// - create → $create() to local DB
// - update → $update() to local DB
// - delete → $delete() from local DB
```

### Reactive Streams

```dart
// Watch a single record (reactive stream)
client.collection('posts').watchRecord('record_id').listen((record) {
  // Fires on local DB changes
});

// Watch a collection with filter
client.collection('posts').watchRecords(
  filter: "status = 'published'",
  sort: '-created',
).listen((records) {
  // Fires whenever matching records change locally
});
```

## Common Patterns

### Offline-First Create

```dart
// Default cacheAndNetwork: tries server, falls back to cache
final record = await client.collection('posts').create(
  body: {'title': 'My Post', 'content': '...'},
);
// If offline: saved locally with synced=false, isNew=true
// Will auto-sync when connectivity returns
```

### Force Network Only

```dart
// Throws if offline or server fails
final record = await client.collection('posts').getOne(
  'record_id',
  requestPolicy: RequestPolicy.networkOnly,
);
```

### Local-Only Records

```dart
// Never syncs to server
final localRecord = await client.collection('drafts').create(
  body: {'title': 'Draft'},
  requestPolicy: RequestPolicy.cacheOnly,
);
// Stored with noSync=true
```

### Ensure Fresh Data

```dart
// Force reconciliation before displaying data
await client.collection('posts').reconcileWithServer();
final posts = await client.collection('posts').getFullList(
  requestPolicy: RequestPolicy.cacheOnly,
);
```

### Wait for Sync to Complete

```dart
// The client exposes a sync completer
await client.waitForSync(); // Waits for current sync operation to finish
```

## Database Access

Direct database access for advanced queries:

```dart
// Raw query with PocketBase filter syntax
final results = await client.db.$query(
  'posts',
  filter: "status = 'published' && author.name ~ 'John'",
  sort: '-created',
  expand: 'author',
  limit: 10,
).get();

// Full-text search (uses FTS5)
final searchResults = await client.collection('posts')
  .search('flutter tutorial')
  .get();

// Count records
final count = await client.db.$count('posts');
```

## Filter Parser

The library converts PocketBase filter syntax to SQL:

```dart
// Supported operators:
// =, !=, >, >=, <, <=
// ~ (contains/LIKE)
// && (AND), || (OR)
// Parentheses for grouping

// Example filters:
"status = 'active'"
"created >= '2024-01-01'"
"title ~ 'flutter'"  // LIKE '%flutter%'
"(status = 'draft' || status = 'review') && author = 'abc123'"
```

## File Caching

```dart
// Files are cached in BlobFiles table
// Use PocketBaseImageProvider for Flutter images:

Image(
  image: PocketBaseImageProvider(
    client,
    recordId: 'xxx',
    filename: 'avatar.png',
    collection: 'users',
  ),
)
```

## Connectivity Handling

```dart
// Check current status
final isOnline = client.connectivity.isConnected;

// Listen to changes
client.connectivity.statusStream.listen((isConnected) {
  if (isConnected) {
    // Sync automatically triggered
  }
});
```

## Error Handling

```dart
try {
  await client.collection('posts').getOne('id');
} on ClientException catch (e) {
  // PocketBase API error
  print('Status: ${e.statusCode}');
  print('Response: ${e.response}');
} catch (e) {
  // Network or other error
  // With cacheAndNetwork, will fallback to cache before throwing
}
```

## Key Files Reference

| File | Key Contents |
|------|--------------|
| `lib/src/pocketbase/services/service.dart` | `ServiceMixin`, `RequestPolicy`, all CRUD implementations |
| `lib/src/pocketbase/services/records.dart` | `$RecordService`, `pending()`, `reconcileWithServer()`, `retryLocal()` |
| `lib/src/pocketbase/pocketbase.dart` | `$PocketBase`, connectivity handling, `_retrySyncForAllServices()` |
| `lib/src/database/database.dart` | Drift DB, `$query()`, `$create()`, `$update()`, `$delete()`, `mergeLocal()`, `setLocal()` |
| `lib/src/database/filter_parser.dart` | PocketBase filter → SQL WHERE conversion |
| `lib/src/pocketbase/services/connectivity.dart` | `ConnectivityService` singleton |

## Summary: Mental Model

1. **Default policy is `cacheAndNetwork`** - tries server, falls back to cache, queues for retry
2. **Reads merge, they don't replace** - `mergeLocal()` adds/updates but never deletes
3. **Deletions require reconciliation** - either via realtime, connectivity restore, or manual call
4. **Pending records have `synced=false`** - query with `pending()` to see what needs sync
5. **Local-only uses `noSync=true`** - created with `cacheOnly` policy, never syncs
6. **Connectivity triggers sync** - both restore and app resume trigger two-phase sync
