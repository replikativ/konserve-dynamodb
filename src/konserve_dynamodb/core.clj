(ns konserve-dynamodb.core
  "DynamoDB based konserve backend."
  (:require
   [clojure.core.async :as async]
   [konserve.protocols :as protocols]
   [konserve-dynamodb.layout :as layout]
   [konserve.impl.defaults :refer [absent connect-default-store normalize-store-config]]
   [konserve.impl.storage-layout :refer [PBackingStore PBackingBlob PBackingLock
                                         PMultiWriteBackingStore PMultiReadBackingStore
                                         PReadMissSafe store-key-not-found-ex
                                         PBatchDeleteBackingStore PKeyPageBackingStore
                                         PConditionalDeleteBackingStore
                                         -delete-store]]
   [konserve.utils :refer [async+sync *default-sync-translation*]]
   [konserve.secret :as secret]
   [konserve.store :as store]
   [superv.async :refer [go-try- <?-]]
   [replikativ.logging :as log])
  (:import
   (java.io ByteArrayInputStream)
   (java.net URI)
   (java.nio ByteBuffer)
   (java.security MessageDigest)
   (java.util HashMap Map ArrayList)
   (software.amazon.awssdk.auth.credentials AwsBasicCredentials AwsSessionCredentials StaticCredentialsProvider)
   (software.amazon.awssdk.core SdkBytes)
   (software.amazon.awssdk.core.exception SdkException)
   (software.amazon.awssdk.services.dynamodb DynamoDbClient)
   (software.amazon.awssdk.services.dynamodb.model
    AttributeDefinition
    AttributeDefinition$Builder
    AttributeValue
    BatchGetItemRequest
    BatchGetItemResponse
    BatchWriteItemRequest
    BatchWriteItemResponse
    DeleteRequest
    PutRequest
    WriteRequest
    CreateTableRequest
    CreateTableRequest$Builder
    Delete
    DeleteItemRequest
    DeleteItemResponse
    DeleteTableRequest
    DescribeTableRequest
    DescribeTableResponse
    DynamoDbException
    GetItemRequest
    GetItemResponse
    KeysAndAttributes
    KeySchemaElement
    KeySchemaElement$Builder
    KeyType
    ProvisionedThroughput
    ProvisionedThroughput$Builder
    Put
    PutItemRequest
    PutItemRequest$Builder
    ConditionalCheckFailedException
    PutItemResponse
    ResourceNotFoundException
    ReturnValuesOnConditionCheckFailure
    ScalarAttributeType
    ScanRequest
    ScanResponse
    TableDescription
    TransactWriteItem
    TransactWriteItemsRequest
    TransactWriteItemsResponse)))

(set! *warn-on-reflection* true)

(defmacro ^:private dynamodb-request [& body]
  `(try
     ~@body
     (catch SdkException e#
       ;; A service message or SDK cause can echo details of a signed request.
       (throw (ex-info "DynamoDB request failed."
                       (cond-> {:type :konserve.dynamodb/request-failed}
                         (instance? DynamoDbException e#)
                         (assoc :status (.statusCode ^DynamoDbException e#))))))))

(defn dynamodb-client
  "Creates a new DynamoDB client using the provided options, with explicit credential handling."
  [{:keys [endpoint region access-key secret session-token]}]
  (let [builder (DynamoDbClient/builder)]
    (when endpoint
      (.endpointOverride builder (URI/create endpoint)))
    (when region
      (.region builder (software.amazon.awssdk.regions.Region/of region)))
    (when access-key
      (let [access-key (secret/reveal access-key)
            secret (secret/reveal secret)
            session-token (secret/reveal session-token)
            credentials (try
                          (if session-token
                            (AwsSessionCredentials/create access-key secret session-token)
                            (AwsBasicCredentials/create access-key secret))
                          (catch RuntimeException _
                            (throw (ex-info "Invalid DynamoDB credentials."
                                            {:type :konserve.dynamodb/invalid-credentials}))))]
        (.credentialsProvider builder (StaticCredentialsProvider/create credentials))))
    (dynamodb-request (.build builder))))

(defn table-exists?
  [^DynamoDbClient client ^String table-name]
  (dynamodb-request
   (try
     (let [^DescribeTableRequest request (-> (DescribeTableRequest/builder)
                                             (.tableName table-name)
                                             .build)]
       (= ^String (.tableStatusAsString ^TableDescription (.table ^DescribeTableResponse (.describeTable client request))) "ACTIVE"))
     (catch ResourceNotFoundException _
       false))))

(defn create-dynamodb-table
  [^DynamoDbClient client table-name {:keys [read-capacity write-capacity]}]
  (let [^AttributeDefinition$Builder attribute-definition-builder (AttributeDefinition/builder)
        ^AttributeDefinition attribute-definition (-> attribute-definition-builder
                                                      (.attributeName "Key")
                                                      (.attributeType ScalarAttributeType/S)
                                                      .build)
        ^KeySchemaElement$Builder key-schema-builder (KeySchemaElement/builder)
        ^KeySchemaElement key-schema (-> key-schema-builder
                                         (.attributeName "Key")
                                         (.keyType KeyType/HASH)
                                         .build)
        ^ProvisionedThroughput$Builder provisioned-throughput-builder (ProvisionedThroughput/builder)
        ^ProvisionedThroughput provisioned-throughput (-> provisioned-throughput-builder
                                                          (.readCapacityUnits read-capacity)
                                                          (.writeCapacityUnits write-capacity)
                                                          .build)

        ^CreateTableRequest$Builder create-table-request-builder
        (CreateTableRequest/builder)

        ;; Explicitly assign the builder at each step with type hints
        ^CreateTableRequest$Builder create-table-request-builder
        (.tableName create-table-request-builder table-name)

        ^CreateTableRequest$Builder create-table-request-builder
        (.attributeDefinitions create-table-request-builder
                               ^"[Lsoftware.amazon.awssdk.services.dynamodb.model.AttributeDefinition;"
                               (into-array AttributeDefinition [attribute-definition]))

        ^CreateTableRequest$Builder create-table-request-builder
        (.keySchema create-table-request-builder
                    ^"[Lsoftware.amazon.awssdk.services.dynamodb.model.KeySchemaElement;"
                    (into-array KeySchemaElement [key-schema]))

        ^CreateTableRequest$Builder create-table-request-builder
        (.provisionedThroughput create-table-request-builder provisioned-throughput)

        ^CreateTableRequest create-table-request
        (.build create-table-request-builder)]
    (dynamodb-request (.createTable client create-table-request))
    (while (not (table-exists? client table-name))
      (Thread/sleep 2000))))

(defn delete-dynamodb-table
  [^DynamoDbClient client ^String table-name]
  (let [^DeleteTableRequest request (-> (DeleteTableRequest/builder)
                                        (.tableName table-name)
                                        .build)]
    (dynamodb-request
     (try
       (.deleteTable client request)
       (catch ResourceNotFoundException _
         nil)))))

(defn ^PutItemResponse put-item
  [^DynamoDbClient client ^String table-name ^HashMap item]
  (let [^PutItemRequest request (-> (PutItemRequest/builder)
                                    (.tableName table-name)
                                    (.item item)
                                    .build)]
    (dynamodb-request (.putItem client request))))

(defn ^TransactWriteItemsResponse transact-write-items
  "Execute multiple write operations in a single, atomic transaction.
   Limited to 100 items per transaction by DynamoDB."
  [^DynamoDbClient client ^ArrayList transact-items]
  (let [^TransactWriteItemsRequest request (-> (TransactWriteItemsRequest/builder)
                                               (.transactItems transact-items)
                                               .build)]
    (dynamodb-request (.transactWriteItems client request))))

(defn ^Map get-item
  [^DynamoDbClient client ^String table-name ^HashMap key ^java.lang.Boolean consistent-read?]
  ;; A missing item is an empty map. Service failures must reach the caller;
  ;; treating throttling or authentication errors as absence can corrupt updates.
  (let [^GetItemRequest request (-> (GetItemRequest/builder)
                                    (.tableName table-name)
                                    (.key key)
                                    (.consistentRead consistent-read?)
                                    .build)
        ^GetItemResponse response (dynamodb-request (.getItem client request))]
    (into {} (.item response))))

(defn ^DeleteItemResponse delete-item
  [^DynamoDbClient client ^String table-name ^HashMap key]
  (let [^DeleteItemRequest request (-> (DeleteItemRequest/builder)
                                       (.tableName table-name)
                                       (.key key)
                                       .build)]
    (dynamodb-request (.deleteItem client request))))

(defn ^ScanResponse scan-table
  ([client table-name] (scan-table client table-name nil))
  ([client table-name start-key] (scan-table client table-name start-key false))
  ([^DynamoDbClient client ^String table-name start-key consistent-read?]
   (let [request (-> (cond-> (-> (ScanRequest/builder) (.tableName table-name) (.consistentRead (boolean consistent-read?)))
                       (seq start-key) (.exclusiveStartKey ^Map start-key))
                     .build)]
     (dynamodb-request (.scan client ^ScanRequest request)))))

(defn- batch-read-backoff!
  [attempt]
  ;; Full jitter, capped at one second; at most eight retries per batch.
  (Thread/sleep (long (rand-int (inc (min 1000 (* 25 (bit-shift-left 1 attempt))))))))

(defn ^BatchGetItemResponse batch-get-items
  "Fetch up to 100 distinct keys, retrying partial responses with bounded backoff.
   Returns an aggregated BatchGetItemResponse. Exhaustion throws rather than
   presenting unprocessed keys as missing. With `keys-only?` only the \"Key\"
   attribute is returned (an existence check does not need the values)."
  ([client table-name store-keys consistent-read?]
   (batch-get-items client table-name store-keys consistent-read? false))
  ([^DynamoDbClient client ^String table-name store-keys ^Boolean consistent-read? keys-only?]
   (when (seq store-keys)
     (let [keys-list (mapv (fn [store-key]
                             {"Key" (.build (.s (AttributeValue/builder) store-key))})
                           (distinct store-keys))
           ^KeysAndAttributes keys-and-attrs (-> (cond-> (-> (KeysAndAttributes/builder)
                                                             (.keys ^java.util.Collection keys-list)
                                                             (.consistentRead consistent-read?))
                                                   ;; `Key` is a reserved word in expressions.
                                                   keys-only? (-> (.projectionExpression "#k")
                                                                  (.expressionAttributeNames ^Map {"#k" "Key"})))
                                                 .build)]
       (loop [pending {table-name keys-and-attrs}
              items []
              attempt 0]
         (let [request (-> (BatchGetItemRequest/builder)
                           (.requestItems ^Map pending)
                           .build)
               ^BatchGetItemResponse response (dynamodb-request (.batchGetItem client ^BatchGetItemRequest request))
               items (into items (get (.responses response) table-name))
               remaining (.unprocessedKeys response)]
           (if (empty? remaining)
             (-> (BatchGetItemResponse/builder)
                 (.responses ^Map {table-name items})
                 .build)
             (if (>= attempt 8)
               (throw (ex-info "DynamoDB batch read retries exhausted"
                               {:type :konserve.dynamodb/batch-read-incomplete
                                :table table-name
                                :attempts (inc attempt)
                                :unprocessed-count (reduce + (map #(count (.keys ^KeysAndAttributes %))
                                                                  (vals remaining)))}))
               (do
                 (batch-read-backoff! attempt)
                 (recur remaining items (inc attempt)))))))))))

(def ^:const batch-delete-limit
  "BatchWriteItem accepts at most 25 write requests per call."
  25)

(def ^:const batch-delete-retries
  "Retries of UnprocessedItems per BatchWriteItem chunk before giving up."
  8)

(defn- delete-requests [table-name store-keys]
  {table-name (mapv (fn [store-key]
                      (let [^DeleteRequest delete (-> (DeleteRequest/builder)
                                                      (.key ^Map {"Key" (layout/string-attr store-key)})
                                                      .build)]
                        (-> (WriteRequest/builder) (.deleteRequest delete) .build)))
                    store-keys)})

(defn- unprocessed-keys [^Map unprocessed table-name]
  (into #{} (map (fn [^WriteRequest w]
                   (layout/string-of (get (.key (.deleteRequest w)) "Key"))))
        (get unprocessed table-name)))

(defn- batch-delete-chunk!
  "Send one BatchWriteItem of at most 25 deletes and its bounded retries of the
   unprocessed items. Every response confirms the keys it processed, so they are
   added to `acc`'s `:deleted` at once, before any retry. Keys still unprocessed
   after the retries are added to `:failed`. A request that throws has an unknown
   outcome: if no key of the whole batch is confirmed yet, the error is rethrown;
   otherwise the keys it carried go to `:failed` and `acc` records the `:error`."
  [^DynamoDbClient client ^String table-name acc chunk]
  (loop [pending (vec chunk) attempt 0 acc acc]
    (let [response (try
                     (let [^BatchWriteItemRequest request (-> (BatchWriteItemRequest/builder)
                                                              (.requestItems ^Map (delete-requests table-name pending))
                                                              .build)]
                       (dynamodb-request (.batchWriteItem client request)))
                     (catch Exception e e))]
      (if (instance? Exception response)
        (if (empty? (:deleted acc))
          (throw ^Exception response)
          (-> acc
              (assoc :error response)
              (update :failed into (map (fn [k] [k response])) pending)))
        (let [remaining (unprocessed-keys (.unprocessedItems ^BatchWriteItemResponse response) table-name)
              acc (update acc :deleted into (remove remaining) pending)]
          (cond
            (empty? remaining) acc

            (>= attempt batch-delete-retries)
            (let [failure (ex-info "DynamoDB BatchWriteItem left items unprocessed after retries"
                                   {:type :konserve.dynamodb/batch-delete-incomplete
                                    :table table-name
                                    :attempts (inc attempt)})]
              (update acc :failed into (map (fn [k] [k failure])) (filter remaining pending)))

            :else
            (do (batch-read-backoff! attempt)
                (recur (filterv remaining pending) (inc attempt) acc))))))))

(defn batch-delete-items!
  "Delete `store-keys` with BatchWriteItem DeleteRequests: non-atomic, at most 25
   keys per request, idempotent (deleting a missing item succeeds). Unprocessed
   items are retried with bounded backoff; keys still unprocessed afterwards are
   reported in `:failed`. Returns {:deleted #{...} :failed {key diagnostic}}
   covering every distinct requested key exactly once.

   A request that throws (transport, or throttling the SDK's own retries did not
   overcome) has an unknown outcome. Before any key is confirmed the error is
   rethrown. After that, the confirmed keys are not discarded: the keys of the
   failed request and of every chunk not yet sent are reported in `:failed` with
   the error, and no further request is sent."
  [^DynamoDbClient client ^String table-name store-keys]
  (-> (reduce
       (fn [acc chunk]
         (if-let [error (:error acc)]
           (update acc :failed into (map (fn [k] [k error])) chunk)
           (batch-delete-chunk! client table-name acc chunk)))
       {:deleted #{} :failed {}}
       (partition-all batch-delete-limit (distinct store-keys)))
      (dissoc :error)))

(defn- blocking
  "Run `f`, which blocks on DynamoDB requests and retry backoff, on the calling
   thread in sync mode and on its own thread in async mode, so that a long batch
   does not hold one of core.async's few dispatch threads. The async channel
   yields the result or the exception, as `go-try-` does."
  [env f]
  (if (:sync? env)
    (f)
    (async/thread (try (f) (catch Throwable e e)))))

(defn scan-key-page
  "One bounded page of the table's physical keys. Scan with `limit` items read
   (DynamoDB also stops a page at 1 MB read), projecting only the key attribute.
   `cursor` is nil to start, else the last key of the previous page (the table's
   only key attribute is the hash key `Key`). Fragment items are internal to this
   layout and left out, as `-keys` leaves them out; so a page can be empty and
   still have a next cursor. Returns {:keys [...] :cursor next-or-nil}."
  [^DynamoDbClient client ^String table-name cursor limit consistent-read?]
  (let [request (-> (cond-> (-> (ScanRequest/builder)
                                (.tableName table-name)
                                (.limit (int limit))
                                (.consistentRead (boolean consistent-read?))
                                (.projectionExpression "#k")
                                (.expressionAttributeNames ^Map {"#k" "Key"}))
                      cursor (.exclusiveStartKey ^Map {"Key" (layout/string-attr cursor)}))
                    .build)
        ^ScanResponse response (dynamodb-request (.scan client ^ScanRequest request))
        next-key (.lastEvaluatedKey response)]
    {:keys (into [] (comp (map #(layout/string-of (get % "Key")))
                          (remove layout/fragment-key?))
                 (.items response))
     :cursor (when (seq next-key)
               (layout/string-of (get next-key "Key")))}))

(defn batch-write-fragments!
  "Stage at most 25 immutable 300 KiB fragments. Even with base64 and envelope
   overhead this stays below BatchWriteItem's 16 MiB wire limit. Retry only
   UnprocessedItems; callers must not publish manifests until this succeeds."
  [^DynamoDbClient client table items]
  (when (> (count items) 25)
    (throw (ex-info "Fragment batch exceeds 25 items" {:type :konserve.dynamodb/invalid-fragment-batch})))
  (when (seq items)
    (let [requests (mapv (fn [item]
                           (when-not (and (layout/fragment-key? (layout/string-of (get item "Key")))
                                          (= #{"Key" "Fragment"} (set (keys item)))
                                          (<= (alength ^bytes (layout/bytes-of (get item "Fragment"))) layout/fragment-size))
                             (throw (ex-info "Invalid staged fragment" {:type :konserve.dynamodb/invalid-fragment-batch})))
                           (let [^PutRequest put (-> (PutRequest/builder) (.item ^Map item) .build)]
                             (-> (WriteRequest/builder) (.putRequest put) .build))) items)]
      (loop [pending {table requests} attempt 0]
        (let [request (-> (BatchWriteItemRequest/builder) (.requestItems ^Map pending) .build)
              ^BatchWriteItemResponse response (dynamodb-request (.batchWriteItem client ^BatchWriteItemRequest request))
              remaining (.unprocessedItems response)]
          (when (seq remaining)
            (if (>= attempt 8)
              (throw (ex-info "DynamoDB fragment write retries exhausted"
                              {:type :konserve.dynamodb/batch-write-incomplete
                               :table table :attempts (inc attempt)
                               :unprocessed-count (reduce + (map count (vals remaining)))}))
              (do
                (batch-read-backoff! attempt)
                (recur remaining (inc attempt))))))))))

(defn- stage-fragments!
  [client table plans]
  ;; Fresh generation keys only; logical publication remains a separate atomic
  ;; step after EVERY staging batch has completed successfully.
  (doseq [items (partition-all 25 (mapcat :fragments plans))]
    (batch-write-fragments! client table items)))

(defn- hydrate-item
  [client table item]
  (if-let [{:keys [generation chunks length digest]} (layout/manifest item)]
    (let [buf (ByteBuffer/allocate (int length))]
      ;; Strong reads for freshly staged immutable fragments. Missing fragments
      ;; are corruption/incomplete storage, never a missing logical key.
      (doseq [indices (partition-all 16 (range chunks))]
        (let [keys (mapv #(layout/fragment-key generation %) indices)
              response (batch-get-items client table keys true)
              found (into {} (map (fn [row] [(layout/string-of (get row "Key")) row]))
                          (get (.responses ^BatchGetItemResponse response) table))]
          (doseq [[i key] (map vector indices keys)]
            (let [attr (get (get found key) "Fragment")
                  bytes (when attr (layout/bytes-of attr))
                  expected (min layout/fragment-size (- length (* i layout/fragment-size)))]
              (when-not (and bytes (= expected (alength ^bytes bytes)))
                (throw (ex-info "Missing or invalid DynamoDB blob fragment"
                                {:type :konserve.dynamodb/incomplete-blob
                                 :key (layout/string-of (get item "Key"))
                                 :fragment key})))
              (.put buf ^bytes bytes)))))
      (let [payload (.array buf)]
        (when-not (MessageDigest/isEqual ^bytes digest (layout/digest payload))
          (throw (ex-info "DynamoDB blob checksum mismatch"
                          {:type :konserve.dynamodb/corrupt-blob
                           :key (layout/string-of (get item "Key"))})))
        (assoc (merge {"Key" (get item "Key")} (layout/unpack payload))
               ::condition-meta (get item "Meta"))))
    item))

(defn- attribute-value-s
  [^String s]
  (.build (.s (AttributeValue/builder) s)))

(defn- attribute-value-b
  [^bytes b]
  (.build (.b (AttributeValue/builder) (SdkBytes/fromByteArray b))))

(defn put-item-conditional
  "PutItem only if the stored `Meta` attribute is still `expected-meta` — or, when
   that is `::absent`, only if the item does not exist. True on success, false
   when DynamoDB refuses.

   DynamoDB evaluates the condition itself, atomically with the write, which is
   what makes this backing's guarantee `:global`: it holds against every writer
   anywhere, not merely those sharing a filesystem or a heap.

   The condition compares the META attribute rather than a separate version
   column. konserve's revision lives inside the serialized metadata, so the meta
   bytes ARE the revision as far as this item is concerned — and comparing them
   needs no schema change, no second attribute to keep in step, and no migration
   for existing tables. Meta is small; the value is not compared and not sent.

   Expression attribute NAMES for both `Key` and `Meta`: `KEY` is a DynamoDB
   reserved word, and a literal in an expression would be rejected."
  [^DynamoDbClient client ^String table-name ^HashMap item expected-meta]
  (let [absent? (= ::absent expected-meta)
        ^PutItemRequest$Builder builder (-> (PutItemRequest/builder)
                                            (.tableName table-name)
                                            (.item item)
                                            (.expressionAttributeNames
                                             (if absent?
                                               (HashMap. {"#k" "Key"})
                                               (HashMap. {"#m" "Meta"})))
                                            (.conditionExpression
                                             (if absent?
                                               "attribute_not_exists(#k)"
                                               "#m = :m")))
        ^PutItemRequest request (-> (if absent?
                                      builder
                                      (.expressionAttributeValues
                                       builder
                                       (doto (HashMap.) (.put ":m" (attribute-value-b expected-meta)))))
                                    .build)]
    (dynamodb-request
     (try
       (.putItem client request)
       true
       (catch ConditionalCheckFailedException _
         false)))))

(defn delete-item-conditional
  "DeleteItem only if the stored `Meta` attribute is still `expected-meta`, the
   condition of `put-item-conditional`. Returns `:deleted`, `:changed`, or
   `:absent` when the refusal carried no item, which means that there is none.

   When the SDK retries a request whose answer was lost, the first try may have
   deleted the item. That answers `:absent`: it is gone, and by whom is unknown."
  [^DynamoDbClient client ^String table-name ^Map key expected-meta]
  (let [^DeleteItemRequest request (-> (DeleteItemRequest/builder)
                                       (.tableName table-name)
                                       (.key key)
                                       (.expressionAttributeNames ^Map {"#m" "Meta"})
                                       (.expressionAttributeValues ^Map {":m" (attribute-value-b expected-meta)})
                                       (.conditionExpression "#m = :m")
                                       (.returnValuesOnConditionCheckFailure
                                        ReturnValuesOnConditionCheckFailure/ALL_OLD)
                                       .build)]
    (dynamodb-request
     (try
       (.deleteItem client request)
       :deleted
       (catch ConditionalCheckFailedException e
         (if (.hasItem e) :changed :absent))))))

(defrecord DynamoDBBlob
           [table ^String key data ^clojure.lang.Atom fetched-object]

  PBackingBlob

  (-sync
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (let [{:keys [^bytes header ^bytes meta ^bytes value]} @data
                               expected-revision (:expected-revision env)
                               plan (when (and header meta value)
                                      (layout/plan key @data layout/item-limit (true? (:overflow-write? table))))
                               item (:item plan)]
                           (if (and header meta value)
                             (if expected-revision
                               ;; FENCED. konserve has already compared the revision
                               ;; it read against the caller's; the condition closes
                               ;; the window BETWEEN that read and this write, which
                               ;; is the half no counter can do. Both together are
                               ;; the compare-and-set.
                               ;;
                               ;; What was read is in the operation's `:fence-cell`,
                               ;; put there by `-read-header`, because `-sync` runs on
                               ;; a DIFFERENT blob record than the read did —
                               ;; `update-blob` creates its own. An empty cell means no
                               ;; read happened, which for a fenced write is
                               ;; create-if-absent.
                               (do
                                 (stage-fragments! (:client table) (:table table) [plan])
                                 (when-not (put-item-conditional (:client table) (:table table) item
                                                                 (or @(:fence-cell env) ::absent))
                                   (throw (ex-info (str "Conditional write rejected: the stored item is not "
                                                        "the one this write was derived from.")
                                                   {:type :konserve/revision-mismatch
                                                    :key key
                                                    :expected expected-revision}))))
                               (do
                                 (stage-fragments! (:client table) (:table table) [plan])
                                 (put-item (:client table) (:table table) item)))
                             (throw (ex-info "Updating a row is only possible if header, meta, and value are set."
                                             {:data @data})))
                           (reset! data {})))))

  (-close
    [_ env]
    (if (:sync? env) nil (go-try- nil)))

  (-get-lock
    [_ env]
    (if (:sync? env) true (go-try- true)))

  (-read-header
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (when-not @fetched-object
                   (reset! fetched-object (get-item (:client table)
                                                    (:table table)
                                                    (hash-map "Key" (attribute-value-s key))
                                                    ;; A conditional operation must not take a stale
                                                    ;; miss for a key that is gone.
                                                    (or (some? (:fence-cell env))
                                                        (:consistent-read? table)))))
                 (when (contains? @fetched-object "Format")
                   (swap! fetched-object #(hydrate-item (:client table) (:table table) %)))
                 (let [^Map fetched-obj @fetched-object
                       ^AttributeValue attr-value (get fetched-obj "Header")]
                   ;; PReadMissSafe: an absent item is an empty map (GetItem returns
                   ;; no Item), so there is no "Header". Signal not-found; io-operation's
                   ;; read-first path converts it to the caller's :not-found.
                   (when (nil? attr-value)
                     (throw (store-key-not-found-ex key)))
                   ;; Remember the META for a conditional write or delete. konserve
                   ;; puts the cell into the env of such an operation only, and it
                   ;; lives as long as that operation.
                   (when-let [cell (:fence-cell env)]
                     (when-let [^AttributeValue m (or (get @fetched-object ::condition-meta)
                                                      (get @fetched-object "Meta"))]
                       (reset! cell (.asByteArray ^SdkBytes (.b m)))))
                   (.asByteArray ^SdkBytes (.b attr-value))))))

  (-read-meta
    [_ _meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [^Map fetched-obj @fetched-object
                       ^AttributeValue attr-value (.get fetched-obj "Meta")
                       ^SdkBytes sdk-bytes (.b attr-value)
                       ^bytes byte-array (.asByteArray sdk-bytes)]
                   byte-array))))

  (-read-value
    [_ _meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [^Map fetched-obj @fetched-object
                       ^AttributeValue attr-value (.get fetched-obj "Value")
                       ^SdkBytes sdk-bytes (.b attr-value)
                       ^bytes byte-array (.asByteArray sdk-bytes)]
                   byte-array))))

  (-read-binary
    [_ _meta-size locked-cb env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [^Map fetched-obj @fetched-object
                       ^AttributeValue attr-value (.get fetched-obj "Value")
                       ^SdkBytes sdk-bytes (.b attr-value)
                       ^bytes obj (.asByteArray sdk-bytes)]
                   (locked-cb {:input-stream
                               (ByteArrayInputStream. obj)
                               :size (alength obj)})))))

  (-write-header
    [_ header env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :header header))))

  (-write-meta
    [_ meta env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :meta meta))))

  (-write-value
    [_ value _meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :value value))))

  (-write-binary
    [_ _meta-size blob env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :value blob)))))

(extend-protocol PBackingLock
  Boolean
  (-release [_ env]
    (if (:sync? env) nil (go-try- nil))))

(defrecord DynamoDBStore
           [^DynamoDbClient client ^String table ^java.lang.Boolean consistent-read?]

  ;; DynamoDB evaluates the condition — see `put-item-conditional` — so konserve
  ;; adds no mechanism of its own: no sidecar blob, no lock it would take.
  ;; Declared rather than inferred from the domain, since how far a guarantee
  ;; reaches and who evaluates it are separate questions.
  protocols/PSelfConditionalWrite

  protocols/PConditionalWrite
  ;; `:global`. The comparison happens inside DynamoDB, atomically with the write.
  (-conditional-write-domain [_] :global)

  PBackingStore

  (-create-blob
    [this store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (DynamoDBBlob. this store-key (atom {}) (atom nil)))))

  (-delete-blob
    [_ store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (delete-item client table (hash-map "Key" (attribute-value-s store-key))))))

  (-blob-exists?
    [_ store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (boolean (seq (get-item client
                                                 table
                                                 (hash-map "Key" (attribute-value-s store-key))
                                                 consistent-read?))))))

  (-copy
    [_ from to env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [item (get-item client table (hash-map "Key" (attribute-value-s from)) consistent-read?)]
                   (when item
                     (put-item client table (assoc item "Key" (attribute-value-s to))))))))

  (-atomic-move
    [_ from to env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [item (get-item client table (hash-map "Key" (attribute-value-s from)) consistent-read?)]
                   (when item
                     (put-item client table (assoc item "Key" (attribute-value-s to)))
                     (delete-item client table (hash-map "Key" (attribute-value-s from))))))))

  (-create-store
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (when-not (table-exists? client table)
                   (create-dynamodb-table client table env))
                 (log/info :konserve.dynamodb/table-created "DynamoDB table created."))))

  (-store-exists?
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (table-exists? client table))))

  (-sync-store
    [_ env]
    (if (:sync? env) nil (go-try- nil)))

  (-delete-store
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (if (delete-dynamodb-table client table)
                   (log/info :konserve.dynamodb/store-deleted "DynamoDB store deleted.")
                   (log/info :konserve.dynamodb/table-not-found "DynamoDB table does not exist.")))))

  (-migratable
    [_ _key _store-key env]
    (if (:sync? env) nil (go-try- nil)))

  (-migrate
    [_ _migration-key _key-vec _serializer _read-handlers _write-handlers env]
    (if (:sync? env) nil (go-try- nil)))

  (-keys
    [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (loop [start nil result []]
                   (let [response (scan-table client table start)
                         keys (map #(layout/string-of (get % "Key")) (.items response))
                         result (into result (remove layout/fragment-key? keys))
                         next-key (.lastEvaluatedKey response)]
                     (if (seq next-key) (recur next-key result) result))))))

  ;; Implementation for atomic multi-key writes
  PMultiWriteBackingStore
  (-multi-write-blobs
    [this store-key-values env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (if (> (count store-key-values) 100)
          ;; DynamoDB TransactWriteItems API has a limit of 100 items per transaction
                   (throw (ex-info "DynamoDB TransactWriteItems exceeds item limit (max 100)"
                                   {:type :not-supported
                                    :reason "Too many items for a single transaction"
                                    :item-count (count store-key-values)}))
                   (try
            ;; Create a transact write items request with all our items
                     (let [;; The batch is planned as a whole to fit one transaction: an
                           ;; even per-item share of 4 MiB refused a batch with one large
                           ;; value that fit. Large payloads are staged outside this
                           ;; transaction; every logical key still changes atomically in
                           ;; the single request.
                           plans (layout/plan-batch store-key-values (true? (:overflow-write? this)))
                           _ (stage-fragments! client table plans)
                           ^ArrayList transact-items (ArrayList.)
                           _ (doseq [{:keys [item]} plans]
                               (let [^Put request (-> (Put/builder) (.tableName table) (.item ^Map item) .build)]
                                 (.add transact-items
                                       (-> (TransactWriteItem/builder)
                                           (.put request)
                                           .build))))
                           _ (when (seq plans) (transact-write-items client transact-items))
                  ;; If we get here, all writes succeeded
                  ;; Create a result map with all keys mapping to true
                           results (into {} (map (fn [[store-key _]] [store-key true]) store-key-values))]
                       results)
            ;; Handle any transaction errors
                     (catch Exception e
                       (log/warn :konserve.dynamodb/transact-write-failed "DynamoDB TransactWriteItems failed.")
                       (throw (ex-info "DynamoDB TransactWriteItems failed"
                                       {:type :konserve.dynamodb/transaction-failed
                                        :reason "Transaction failed"}
                                       e))))))))

  (-multi-delete-blobs
    [_ store-keys env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [unique-keys (vec (distinct store-keys))]
                   (cond
                     (empty? unique-keys) {}

                     ;; DynamoDB TransactWriteItems API has a limit of 100 items per transaction
                     (> (count unique-keys) 100)
                     (throw (ex-info "DynamoDB TransactWriteItems exceeds item limit (max 100)"
                                     {:type :not-supported
                                      :reason "Too many items for a single transaction"
                                      :item-count (count unique-keys)}))

                     :else
                     (try
                       ;; The pre-read only REPORTS which keys existed. It is strongly
                       ;; consistent whatever the store's `consistent-read?`, and it does
                       ;; not decide what is deleted: every requested key is deleted. An
                       ;; eventually consistent read could miss a fresh item, and deleting
                       ;; only the keys found would leave it stored while the caller is
                       ;; told it is gone. A Delete without a condition is idempotent.
                       (let [^BatchGetItemResponse response (batch-get-items client table unique-keys true true)
                             existing-keys (into #{}
                                                 (map #(layout/string-of (get % "Key")))
                                                 (get (.responses response) table))
                             ^ArrayList transact-items (ArrayList.)]
                         (doseq [store-key unique-keys]
                           (let [^Delete delete-req (-> (Delete/builder)
                                                        (.tableName table)
                                                        (.key ^Map {"Key" (attribute-value-s store-key)})
                                                        .build)]
                             (.add transact-items (-> (TransactWriteItem/builder) (.delete delete-req) .build))))
                         (transact-write-items client transact-items)
                         ;; Return map showing which keys existed
                         (into {} (map (fn [k] [k (contains? existing-keys k)])) unique-keys))
                       (catch Exception e
                         (log/warn :konserve.dynamodb/transact-delete-failed "DynamoDB TransactWriteItems (delete) failed.")
                         (throw (ex-info "DynamoDB TransactWriteItems (delete) failed"
                                         {:type :konserve.dynamodb/transaction-failed
                                          :reason "Transaction failed"}
                                         e)))))))))

  ;; Leaves the fragments of an overflowing value in place, as every deletion does.
  PConditionalDeleteBackingStore
  (-conditional-delete? [_] true)
  (-delete-blob-if-unchanged
    [_ store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [result (delete-item-conditional client table {"Key" (attribute-value-s store-key)}
                                                       @(:fence-cell env))]
                   (when-not (= :deleted result)
                     (throw (ex-info (str "Conditional delete rejected: the stored item is not "
                                          "the one this delete was derived from.")
                                     (cond-> {:type :konserve/revision-mismatch
                                              :key store-key
                                              :expected (:expected-revision env)}
                                       (= :absent result) (assoc :actual absent)))))))))

  ;; Non-atomic deletion for `k/batch-dissoc` and `konserve.gc/sweep!`. Without it
  ;; konserve would fall back to the atomic multi-delete above in chunks of 100:
  ;; a transaction costs twice the write capacity, is cancelled whole by one
  ;; conflicting writer, and needs a pre-read. BatchWriteItem has none of that.
  PBatchDeleteBackingStore
  (-batch-delete-blobs
    [_ store-keys env]
    (blocking env #(batch-delete-items! client table store-keys)))

  ;; Bounded key enumeration for `konserve.gc/sweep!`: one Scan page at a time
  ;; instead of `-keys` materializing the whole table.
  PKeyPageBackingStore
  (-key-page-blobs
    [_ cursor env]
    (blocking env
              #(let [limit (:limit env 1000)]
                 (when-not (and (integer? limit) (<= 1 limit Integer/MAX_VALUE))
                   (throw (ex-info "Key page :limit must be a positive integer"
                                   {:type :konserve.dynamodb/invalid-page-limit :limit limit})))
                 (scan-key-page client table cursor limit consistent-read?))))

  PMultiReadBackingStore
  (-multi-read-blobs
    [this store-keys env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (if (empty? store-keys)
                   {}
                   (if (> (count store-keys) 100)
                     ;; DynamoDB BatchGetItem API has a limit of 100 items per request
                     (throw (ex-info "DynamoDB BatchGetItem exceeds item limit (max 100)"
                                     {:type :not-supported
                                      :reason "Too many items for a single request"
                                      :item-count (count store-keys)}))
                     (try
                       (let [^BatchGetItemResponse response (batch-get-items client table store-keys consistent-read?)
                             ;; Get the items that were found for our table
                             found-items (when response
                                           (get (.responses response) table))]
                         ;; Build sparse map of store-key -> DynamoDBBlob with pre-populated data
                         (if found-items
                           (reduce (fn [acc ^java.util.Map item]
                                     (let [^AttributeValue key-attr (.get item "Key")
                                           store-key (.s key-attr)
                                           ;; Pre-populate fetched-object with the item data (eager loading)
                                           blob (DynamoDBBlob. this store-key (atom {}) (atom (into {} item)))]
                                       (assoc acc store-key blob)))
                                   {}
                                   found-items)
                           {}))
                       (catch Exception e
                         (log/warn :konserve.dynamodb/batch-get-failed "DynamoDB BatchGetItem failed.")
                         (throw (ex-info "DynamoDB BatchGetItem failed"
                                         (merge {:type :konserve.dynamodb/batch-read-failed}
                                                (ex-data e))
                                         e))))))))))

;; DynamoDB reads are read-miss-safe: -create-blob only constructs a DynamoDBBlob
;; (no side effect), and -read-header throws store-key-not-found-ex when GetItem
;; returns no item (empty map, no "Header"). So io-operation skips the -blob-exists?
;; probe — a read is one GetItem, and update-in/assoc-in/bassoc drop their probe too.
(extend-type DynamoDBStore
  PReadMissSafe)

(defn- open-store [dynamodb-spec client {:keys [opts] :as params}]
  (let [overflow-write? (get dynamodb-spec :overflow-write? false)
        _ (when-not (boolean? overflow-write?)
            (throw (ex-info ":overflow-write? must be boolean" {:overflow-write? overflow-write?})))
        complete-opts (merge {:sync? true :read-capacity 5 :write-capacity 5} opts)
        ^String table-name (:table dynamodb-spec)
        ^java.lang.Boolean consistent-read? (or (:consistent-read? dynamodb-spec) false)
        backing (assoc (DynamoDBStore. client table-name consistent-read?)
                       :konserve/max-multi-write-items 100
                       :overflow-write? overflow-write?)
        config (merge {:opts               complete-opts
                       :config             {:sync-blob? true
                                            :in-place? true
                                            :no-backup? true
                                            :lock-blob? true}
                       :buffer-size        (* 1024 1024)}
                      (dissoc params :opts :config))
        ;; `:config` IS forwarded now. It used to be dissoc'd, so the literal
        ;; default always won and a caller could not configure compression or
        ;; encryption at all -- the blob header carried a 0 whatever they
        ;; asked for. Merged onto the defaults rather than replacing them, so
        ;; a partial `:config` keeps the rest.
        ;;
        ;; Normalised BEFORE our own serializer default is filled: emitting
        ;; `:default-serializer` would trip konserve's deprecation warning on
        ;; every connect whatever the caller passed, and filling first would
        ;; let it occupy the slot and silently drop a caller's older spelling.
        config (-> config
                   (assoc :config (merge {:sync-blob? true
                                          :in-place? true
                                          :no-backup? true
                                          :lock-blob? true}
                                         (store/wrap-credentials (:config params))))
                   normalize-store-config
                   (update-in [:config :encoding]
                              #(merge {:serializer :FressianSerializer} %)))]
    (connect-default-store backing config)))

(defn- close-client! [^DynamoDbClient client]
  ;; Cleanup must preserve the original request error.
  (try (.close client)
       (catch Exception _
         (log/warn :konserve.dynamodb/client-close-failed "Could not close DynamoDB client."))))

(defn connect-store [spec & {:keys [opts] :as params}]
  (async+sync (get opts :sync? true) *default-sync-translation*
              (go-try-
               (let [client (dynamodb-client spec)]
                 (try
                   (<?- (open-store spec client params))
                   (catch Throwable e
                     (close-client! client)
                     (throw e)))))))

(defn delete-store
  [{:keys [table] :as spec} & {:keys [opts]}]
  (async+sync (get opts :sync? true) *default-sync-translation*
              (go-try-
               (let [client (dynamodb-client spec)]
                 (try
                   (-delete-store (DynamoDBStore. client table false) {:sync? true})
                   (finally (close-client! client)))))))

(defn store-exists?
  [{:keys [table] :as spec} & {:keys [opts]}]
  (async+sync (get opts :sync? true) *default-sync-translation*
              (go-try-
               (let [client (dynamodb-client spec)]
                 (try (table-exists? client table)
                      (finally (close-client! client)))))))

(defn release
  "Release the store connection."
  [store env]
  (async+sync (:sync? env) *default-sync-translation*
              (go-try-
               (let [^DynamoDBStore backing (:backing store)
                     ^DynamoDbClient client (:client backing)]
                 (.close client)))))

(comment
  ;; Testing and usage example:
  (require '[konserve.core :as k]
           '[clojure.core.async :refer [<!!]])

  ;; DynamoDB configuration
  (def dynamodb-spec {:region "us-west-2"
                      :table "konserve-dynamodb2"
                      :access-key (System/getenv "AWS_ACCESS_KEY_ID")
                      :secret (System/getenv "AWS_SECRET_ACCESS_KEY")})

  ;; Connect to the store
  (def store (<!! (connect-store dynamodb-spec :opts {:sync? false})))

  ;; Test inserting and retrieving data
  (time (<!! (k/assoc-in store ["foo"] {:foo "baz"} {:sync? false})))

  (<!! (k/get-in store ["foo"] nil {:sync? false}))

  ;; Check if a key exists
  (<!! (k/exists? store "foo" {:sync? false}))

  ;; Update data
  (time (k/assoc-in store ["bar"] 42 {:sync? true}))

  (k/update-in store ["bar"] inc {:sync? true})

  (k/get-in store ["bar"] nil {:sync? true})

  ;; Remove data
  (k/dissoc store ["bar"] {:sync? true})

  ;; List keys
  (k/keys store {:sync? true})

  ;; Release the store connection
  (release store {:sync? true})

  (delete-store dynamodb-spec :opts {:sync? true}))

;; =============================================================================
;; Multimethod Registration for konserve.store dispatch
;; =============================================================================

(defmethod store/-secret-aware? :dynamodb [_] true)

(defn- open-checked [{:keys [region table read-capacity write-capacity] :as spec} opts create?]
  ;; Use the same client for the table check and the returned store. A
  ;; deferred credential may change between two calls to its provider.
  (let [^DynamoDbClient client (dynamodb-client spec)]
    (try
      (let [exists? (table-exists? client table)]
        (when (= create? exists?)
          (throw (ex-info (str "DynamoDB table " (if create? "already exists: " "does not exist: ") table)
                          {:table table :region region})))
        (when create?
          (create-dynamodb-table client table {:read-capacity (or read-capacity 5)
                                               :write-capacity (or write-capacity 5)}))
        (open-store spec client {:opts (assoc opts :sync? true) :config (:config spec)}))
      (catch Throwable e
        (close-client! client)
        (throw e)))))

(defmethod store/-connect-store :dynamodb
  [config opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try- (open-checked config opts false))))

(defmethod store/-create-store :dynamodb
  [config opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try- (open-checked config opts true))))

(defmethod store/-store-exists? :dynamodb
  [config opts]
  (store-exists? config :opts (merge {:sync? false} opts)))

(defmethod store/-delete-store :dynamodb
  [config opts]
  (delete-store config :opts (merge {:sync? false} opts)))

(defmethod store/-release-store :dynamodb
  [_config store opts]
  (release store opts))
