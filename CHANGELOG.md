# Changelog

All notable, user-visible changes to konserve-dynamodb are documented here.

## Unreleased

### Changed
- The read of a conditional write is strongly consistent, also with
  `:consistent-read? false`: a stale read refused writes that were not in conflict.
- `DynamoDBStore` has no `read-cache` field any more. What a conditional operation
  read is kept with that operation (konserve's `:fence-cell`).
- **X-Ray is no longer a dependency.** `aws-xray-recorder-sdk-aws-sdk-v2` was
  declared but never used, and it put AWS SDK v1, Jackson 2.12 and ion-java 1.0.2
  (CVE-2024-21634) on every consumer's classpath. The `:x-ray?` key shown in the
  README was never read; it is removed from the example.
- AWS SDK 2.29 → 2.59, konserve 0.9.415.

### Fixed
- **A multi-key write with one large value no longer fails when the batch fits.**
  Since the oversized-blob support, `multi-assoc` gave every item an even share of
  the 4 MiB transaction budget, so with `:overflow-write? false` (the default) a
  batch such as Datahike's commit, one large index node among many small ones,
  failed with `:konserve.dynamodb/overflow-disabled` although every item and the
  whole batch fit DynamoDB's limits. The batch is now planned as a whole: values
  stay inline while each fits the item limit and the batch fits the
  transaction; with overflow writes enabled the largest move out until it does.

### Added
- **Conditional deletes (`k/dissoc` with `:expected-revision`).** The backing
  implements konserve's `PConditionalDeleteBackingStore` with a `DeleteItem` whose
  `ConditionExpression` compares the item's metadata. `konserve.gc/sweep!` uses it:
  a key rewritten after it was listed is kept, and each key with a revision is
  deleted on its own (a `GetItem` and a `DeleteItem`) instead of in a batch.
  Requires konserve `0.9.429`.
- **Secret-wrapped DynamoDB credentials.** `:access-key`, `:secret`, and the
  optional `:session-token` accept `konserve.secret/secret`,
  `konserve.secret/ref`, and plain strings. Credentials are revealed when the
  AWS client is built. Store diagnostics omit connection configs and raw SDK
  errors. Requires Konserve 0.9.417.
- **Paged key listing and native batch deletion for GC sweeps.** The DynamoDB backing
  implements konserve's `PKeyPageBackingStore` (one `Scan` page at a time, key
  attribute only, the last key as cursor) and `PBatchDeleteBackingStore`
  (`BatchWriteItem` deletes, 25 keys per request, unprocessed items retried with
  bounded backoff and then reported as failed). `konserve.gc/sweep!` and
  `k/batch-dissoc` use them instead of listing the whole table with `k/keys` and
  deleting through 100-key transactions. Requires konserve `0.9.407`+.
- **Read-miss-safe reads (one GetItem, no probe).** The DynamoDB backing implements
  konserve's `PReadMissSafe` and `-read-header` throws `store-key-not-found-ex` when
  GetItem returns no item (an absent key has no "Header"). On a konserve that supports
  the marker the redundant `-blob-exists?` GetItem probe is dropped, so a read is a
  single GetItem, and read-modify-write ops (`update-in` / `assoc-in` / `bassoc`) skip
  it too. Requires konserve `0.9.354`+.

### Changed
- konserve `0.9.342` → `0.9.354` → `0.9.407`.

### Fixed
- **`multi-dissoc` deletes every requested key.** It used to pre-read the keys with the
  store's read consistency (eventual by default) and delete only the keys that read
  found, so a key written just before could stay stored while it was reported as
  deleted. Every requested key is now deleted in the transaction; the strongly
  consistent pre-read only reports which keys existed.
- CI now runs the compliance suite (sync + async) against a DynamoDB Local service
  container, plus a smoke load-check that catches a stale konserve pin; the release is
  gated on both.
