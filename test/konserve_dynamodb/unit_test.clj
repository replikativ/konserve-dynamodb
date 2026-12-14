(ns konserve-dynamodb.unit-test
  "Deterministic service failures; no AWS credentials or emulator required."
  (:require [clojure.core.async :refer [<!!]]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [konserve-dynamodb.core :as dynamo]
            [konserve-dynamodb.layout :as layout]
            [konserve.impl.storage-layout :as sl]
            [konserve.secret :as secret]
            [konserve.store :as store])
  (:import [java.lang.reflect Proxy InvocationHandler]
           [java.util HashMap UUID]
           [software.amazon.awssdk.services.dynamodb DynamoDbClient]
           [software.amazon.awssdk.services.dynamodb.model
            AttributeValue BatchGetItemResponse BatchWriteItemResponse DynamoDbException TransactWriteItemsResponse GetItemResponse KeysAndAttributes
            ScanResponse TransactWriteItem WriteRequest]))

(defn- fake-client [f]
  (Proxy/newProxyInstance
   (.getClassLoader DynamoDbClient)
   (into-array Class [DynamoDbClient])
   (reify InvocationHandler
     (invoke [_ _ method args]
       (f (.getName method) (first args))))))

(defn- key-item [k]
  {"Key" (-> (AttributeValue/builder) (.s k) .build)})

(defn- batch-response [items unprocessed]
  (-> (BatchGetItemResponse/builder)
      (.responses ^java.util.Map {"test" items})
      (.unprocessedKeys ^java.util.Map unprocessed)
      .build))

(deftest dynamodb-connect-drops-raw-sdk-errors
  (let [token "private-dynamodb-sdk-token"
        spec {:backend :dynamodb :id (UUID/randomUUID) :table "test"
              :session-token (secret/secret token)}
        failure (-> (DynamoDbException/builder)
                    (.statusCode 403)
                    (.message (str "Rejected request with token " token))
                    (.cause (ex-info "Signed request" {:token token}))
                    .build)]
    (with-redefs [dynamo/dynamodb-client (constantly (fake-client (fn [_ _] (throw failure))))]
      (doseq [e [(try (store/connect-store spec {:sync? true}) (catch Exception e e))
                 (<!! (store/connect-store spec {:sync? false}))]]
        (is (= {:type :konserve.dynamodb/request-failed :status 403} (ex-data e)))
        (is (nil? (ex-cause e)))
        (is (not (str/includes? (pr-str [(ex-message e) (ex-data e) e]) token)))))))

(deftest temporary-clients-are-closed
  (let [closed (atom 0)
        client (fake-client (fn [method _]
                              (when (= "close" method) (swap! closed inc))
                              nil))
        spec {:backend :dynamodb :id (UUID/randomUUID) :table "test"}]
    (with-redefs [dynamo/dynamodb-client (constantly client)
                  dynamo/table-exists? (constantly false)
                  dynamo/delete-dynamodb-table (constantly false)]
      (is (false? (store/store-exists? spec {:sync? true})))
      (is (= 1 @closed))
      (<!! (store/delete-store spec {:sync? false}))
      (is (= 2 @closed))
      (is (thrown? clojure.lang.ExceptionInfo (store/connect-store spec {:sync? true})))
      (is (= 3 @closed)))))

(deftest get-item-distinguishes-missing-and-failed
  (let [failure (ex-info "network failure" {:sentinel true})
        key (HashMap. (key-item "a"))]
    (is (= {} (dynamo/get-item
               (fake-client (fn [_ _] (.build (GetItemResponse/builder))))
               "test" key true)))
    (is (identical? failure
                    (try
                      (dynamo/get-item (fake-client (fn [_ _] (throw failure)))
                                       "test" key true)
                      (catch Exception e e))))))

(deftest partial-batch-read-retries-only-unprocessed-keys
  (let [requests (atom [])
        remaining (-> (KeysAndAttributes/builder)
                      (.keys ^java.util.Collection [(key-item "b")])
                      (.consistentRead true)
                      .build)
        client (fake-client
                (fn [_ request]
                  (swap! requests conj request)
                  (if (= 1 (count @requests))
                    (batch-response [(key-item "a")] {"test" remaining})
                    (batch-response [(key-item "b")] {}))))]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (let [response (dynamo/batch-get-items client "test" ["a" "b" "missing" "a"] true)]
          (is (= #{"a" "b"}
                 (set (map #(.s (get % "Key")) (get (.responses response) "test"))))))
        (is (= 2 (count @requests)))
        (is (= 3 (count (.keys (get (.requestItems (first @requests)) "test")))))
        (is (= {"test" remaining} (.requestItems (second @requests))))))))

(deftest incomplete-batch-is-an-error-through-backing-store
  (let [calls (atom 0)
        client (fake-client
                (fn [_ request]
                  (swap! calls inc)
                  (batch-response [] (.requestItems request))))
        backing (dynamo/->DynamoDBStore client "test" true (atom {}))]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (let [error (try (sl/-multi-read-blobs backing ["a"] {:sync? true})
                         (catch Exception e e))]
          (is (= :konserve.dynamodb/batch-read-incomplete (:type (ex-data error))))
          (is (= 1 (:unprocessed-count (ex-data error))))
          (is (some? (ex-cause error)))
          (is (= 9 @calls)))))))

(deftest transaction-errors-are-not-capability-errors
  (let [failure (ex-info "Item size has exceeded the maximum allowed size" {})
        client (fake-client (fn [_ _] (throw failure)))
        backing (dynamo/->DynamoDBStore client "test" true (atom {}))
        error (try
                (sl/-multi-write-blobs backing
                                       {"a" {:header (byte-array 1)
                                             :meta (byte-array 1)
                                             :value (byte-array 1)}}
                                       {:sync? true})
                (catch Exception e e))]
    (is (= :konserve.dynamodb/transaction-failed (:type (ex-data error))))
    (is (identical? failure (ex-cause error)))))

(deftest partial-fragment-batch-retries-before-publication
  (let [calls (atom [])
        requests (atom [])
        client (fake-client
                (fn [method request]
                  (swap! calls conj method)
                  (case method
                    "batchWriteItem"
                    (do (swap! requests conj request)
                        (-> (BatchWriteItemResponse/builder)
                            (.unprocessedItems ^java.util.Map
                             (if (= 1 (count @requests))
                               {"test" [(last (get (.requestItems request) "test"))]} {}))
                            .build))
                    "transactWriteItems" (.build (TransactWriteItemsResponse/builder)))))
        backing (assoc (dynamo/->DynamoDBStore client "test" true (atom {})) :overflow-write? true)]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (sl/-multi-write-blobs backing {"node" {:header (byte-array 1) :meta (byte-array 1)
                                                :value (byte-array (* 700 1024))}} {:sync? true})))
    (is (= ["batchWriteItem" "batchWriteItem" "transactWriteItems"] @calls))
    (is (= 3 (count (get (.requestItems (first @requests)) "test"))))
    (is (= [(last (get (.requestItems (first @requests)) "test"))]
           (get (.requestItems (second @requests)) "test")))))

(deftest exhausted-fragment-batch-never-publishes
  (let [calls (atom [])
        client (fake-client (fn [method request]
                              (swap! calls conj method)
                              (is (= "batchWriteItem" method))
                              (-> (BatchWriteItemResponse/builder)
                                  (.unprocessedItems (.requestItems request)) .build)))
        backing (assoc (dynamo/->DynamoDBStore client "test" true (atom {})) :overflow-write? true)]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (let [error (try (sl/-multi-write-blobs backing
                                                {"node" {:header (byte-array 1) :meta (byte-array 1)
                                                         :value (byte-array (* 700 1024))}} {:sync? true})
                         (catch Exception e e))]
          (is (= :konserve.dynamodb/batch-write-incomplete (:type (ex-data (ex-cause error)))))
          (is (= 9 (count @calls))))))))

(deftest fragment-staging-is-bounded
  (let [sizes (atom [])
        client (fake-client (fn [_ request]
                              (swap! sizes conj (count (get (.requestItems request) "test")))
                              (.build (BatchWriteItemResponse/builder))))
        generation (str (java.util.UUID/randomUUID))
        items (map (fn [i] {"Key" (layout/string-attr (layout/fragment-key generation i))
                            "Fragment" (layout/binary-attr (byte-array 1))}) (range 60))]
    (#'dynamo/stage-fragments! client "test" [{:fragments items}])
    (is (= [25 25 10] @sizes))))

(defn- delete-request-keys [requests]
  (mapv (fn [^WriteRequest w] (.s ^AttributeValue (get (.key (.deleteRequest w)) "Key"))) requests))

(deftest multi-delete-deletes-keys-a-stale-read-missed
  (testing "a pre-read that does not see a key must not keep it from being deleted.
            The read here sees only \"a\", as an eventually consistent read can,
            right after a write of \"b\". Before the fix only \"a\" was deleted
            while multi-dissoc reported \"b\" as gone."
    (let [reads (atom []) transactions (atom [])
          client (fake-client
                  (fn [method request]
                    (case method
                      "batchGetItem" (do (swap! reads conj request)
                                         (batch-response [(key-item "a")] {}))
                      "transactWriteItems" (do (swap! transactions conj request)
                                               (.build (TransactWriteItemsResponse/builder))))))
          ;; The store reads eventually consistently, the default.
          backing (dynamo/->DynamoDBStore client "test" false (atom {}))
          result (sl/-multi-delete-blobs backing ["a" "b" "a"] {:sync? true})]
      (is (= {"a" true "b" false} result))
      (is (= 1 (count @transactions)))
      (is (= ["a" "b"]
             (mapv (fn [^TransactWriteItem t] (.s ^AttributeValue (get (.key (.delete t)) "Key")))
                   (.transactItems (first @transactions))))
          "every requested key is deleted, once, whatever the pre-read saw")
      (let [^KeysAndAttributes ka (get (.requestItems (first @reads)) "test")]
        (is (true? (.consistentRead ka)) "the existence report is strongly consistent")
        (is (= "#k" (.projectionExpression ka)) "and reads no values")))))

(deftest batch-delete-chunks-retries-and-accounts-every-key
  (let [requests (atom [])
        client (fake-client
                (fn [method request]
                  (is (= "batchWriteItem" method))
                  (swap! requests conj (delete-request-keys (get (.requestItems request) "test")))
                  ;; The first call of each chunk leaves its last item unprocessed.
                  (let [items (get (.requestItems request) "test")]
                    (-> (BatchWriteItemResponse/builder)
                        (.unprocessedItems ^java.util.Map
                         (if (> (count items) 1) {"test" [(last items)]} {}))
                        .build))))
        backing (dynamo/->DynamoDBStore client "test" false (atom {}))
        ks (mapv #(str "k" %) (range 30))]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (is (= {:deleted (set ks) :failed {}}
               (sl/-batch-delete-blobs backing (into ks ["k0" "k1"]) {:sync? true})))))
    (is (= [(subvec ks 0 25) ["k24"] (subvec ks 25 30) ["k29"]] @requests)
        "at most 25 keys per request, duplicates sent once, only unprocessed items retried")))

(deftest batch-delete-reports-exhausted-keys-as-failed
  (let [calls (atom 0)
        client (fake-client
                (fn [_ request]
                  (swap! calls inc)
                  (let [items (get (.requestItems request) "test")]
                    (-> (BatchWriteItemResponse/builder)
                        (.unprocessedItems ^java.util.Map
                         {"test" (filterv #(= "stuck" (first (delete-request-keys [%]))) items)})
                        .build))))
        backing (dynamo/->DynamoDBStore client "test" false (atom {}))]
    (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
      (fn []
        (let [{:keys [deleted failed]} (sl/-batch-delete-blobs backing ["a" "stuck" "b"] {:sync? true})]
          (is (= #{"a" "b"} deleted))
          (is (= #{"stuck"} (set (keys failed))))
          (is (= :konserve.dynamodb/batch-delete-incomplete (:type (ex-data (get failed "stuck")))))
          (is (= 9 @calls) "one request plus eight bounded retries"))))))

(deftest batch-delete-transport-errors-throw
  (let [failure (ex-info "network failure" {:sentinel true})
        backing (dynamo/->DynamoDBStore (fake-client (fn [_ _] (throw failure))) "test" false (atom {}))]
    (is (identical? failure (try (sl/-batch-delete-blobs backing ["a"] {:sync? true})
                                 (catch Exception e e))))
    (is (= {:deleted #{} :failed {}} (sl/-batch-delete-blobs backing [] {:sync? true})))))

(deftest key-page-request-and-cursor
  (let [requests (atom [])
        client (fake-client
                (fn [_ request]
                  (swap! requests conj request)
                  (-> (ScanResponse/builder)
                      (.items ^java.util.Collection [(key-item "a") (key-item "konserve.fragment/x/0")])
                      (.lastEvaluatedKey ^java.util.Map (if (= 1 (count @requests))
                                                          (key-item "konserve.fragment/x/0")
                                                          {}))
                      .build)))
        backing (dynamo/->DynamoDBStore client "test" false (atom {}))
        first-page (sl/-key-page-blobs backing nil {:sync? true :limit 2})
        last-page (sl/-key-page-blobs backing (:cursor first-page) {:sync? true :limit 2})
        [r1 r2] @requests]
    (is (= {:keys ["a"] :cursor "konserve.fragment/x/0"} first-page)
        "fragments are not listed, but the cursor may be one")
    (is (= {:keys ["a"] :cursor nil} last-page))
    (is (= 2 (.limit r1)))
    (is (= "#k" (.projectionExpression r1)))
    (is (empty? (.exclusiveStartKey r1)))
    (is (= (key-item "konserve.fragment/x/0") (into {} (.exclusiveStartKey r2))))
    (is (thrown? Exception (sl/-key-page-blobs backing nil {:sync? true :limit 0})))))

(deftest batch-delete-keeps-confirmed-keys-when-a-later-request-throws
  (testing "a request that throws after earlier chunks were confirmed (e.g. throttling
            the SDK's retries did not overcome) does not discard those confirmed
            deletes: the rest is reported failed and no further request is sent"
    (let [failure (ex-info "throttled" {:sentinel true})
          calls (atom 0)
          client (fake-client (fn [_ _]
                                (if (= 1 (swap! calls inc))
                                  (.build (BatchWriteItemResponse/builder))
                                  (throw failure))))
          backing (dynamo/->DynamoDBStore client "test" false (atom {}))
          ks (mapv #(str "k" %) (range 60))
          {:keys [deleted failed] :as result} (sl/-batch-delete-blobs backing ks {:sync? true})]
      (is (= #{:deleted :failed} (set (keys result))))
      (is (= (set (subvec ks 0 25)) deleted))
      (is (= (set (subvec ks 25)) (set (keys failed))))
      (is (every? #(identical? failure %) (vals failed)))
      (is (= 2 @calls)))))

(deftest batch-delete-keeps-keys-a-response-confirmed-when-the-retry-throws
  (testing "DynamoDB processes \"a\", returns \"b\" unprocessed, and the retry of
            \"b\" throws: \"a\" was deleted and is reported so"
    (let [failure (ex-info "throttled" {:sentinel true})
          calls (atom [])
          client (fake-client (fn [_ request]
                                (let [items (get (.requestItems request) "test")]
                                  (swap! calls conj (delete-request-keys items))
                                  (if (= 1 (count @calls))
                                    (-> (BatchWriteItemResponse/builder)
                                        (.unprocessedItems ^java.util.Map {"test" [(last items)]})
                                        .build)
                                    (throw failure)))))
          backing (dynamo/->DynamoDBStore client "test" false (atom {}))]
      (with-redefs-fn {#'dynamo/batch-read-backoff! (fn [_])}
        (fn []
          (is (= {:deleted #{"a"} :failed {"b" failure}}
                 (sl/-batch-delete-blobs backing ["a" "b"] {:sync? true})))
          (is (= [["a" "b"] ["b"]] @calls)))))))

(deftest new-methods-run-async
  (let [failure (ex-info "network failure" {:sentinel true})
        threads (atom #{})
        ok (dynamo/->DynamoDBStore
            (fake-client (fn [method _]
                           (swap! threads conj (.getName (Thread/currentThread)))
                           (case method
                             "batchWriteItem" (.build (BatchWriteItemResponse/builder))
                             "scan" (-> (ScanResponse/builder)
                                        (.items ^java.util.Collection [(key-item "a")])
                                        .build))))
            "test" false (atom {}))
        broken (dynamo/->DynamoDBStore (fake-client (fn [_ _] (throw failure))) "test" false (atom {}))]
    (is (= {:deleted #{"a" "b"} :failed {}}
           (<!! (sl/-batch-delete-blobs ok ["a" "b"] {:sync? false}))))
    (is (= {:keys ["a"] :cursor nil} (<!! (sl/-key-page-blobs ok nil {:sync? false :limit 10}))))
    (is (identical? failure (<!! (sl/-batch-delete-blobs broken ["a"] {:sync? false})))
        "an async failure is delivered on the channel")
    (is (identical? failure (<!! (sl/-key-page-blobs broken nil {:sync? false}))))
    (is (seq @threads))
    (is (not-any? #(.startsWith ^String % "async-dispatch") @threads)
        "requests and retry backoff do not hold a core.async dispatch thread")))
