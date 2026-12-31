(ns konserve-dynamodb.core-test
  (:require
   [clojure.core.async :refer [<!!]]
   [clojure.string :as str]
   [clojure.test :refer [deftest testing is]]
   [konserve-dynamodb.core :as dynamo]
   [konserve.impl.storage-layout :as sl]
   [konserve.secret :as secret]
   [konserve.store :as store]
   [konserve.core :as k]
   [konserve.compliance-test :refer [compliance-test
                                     conditional-write-compliance-test]])
  (:import [java.util UUID]
           [software.amazon.awssdk.auth.credentials AwsCredentialsProvider AwsSessionCredentials]
           [software.amazon.awssdk.services.dynamodb.model DynamoDbException PutItemRequest]))

;; Local DynamoDB configuration (docker run -p 8000:8000 amazon/dynamodb-local)
;; Or use: docker-compose up -d
(def dynamodb-spec
  {:endpoint "http://localhost:8000"
   :region "us-west-2"  ; required but ignored locally
   :table "konserve-dynamodb-test"
   :access-key "dummy"  ; required but ignored locally
   :secret "dummy"
   :id (UUID/randomUUID)  ; Unique store identifier
   })

(deftest dynamodb-secret-credentials-test
  (is (true? (store/-secret-aware? :dynamodb)))
  (let [opts {:sync? true}
        credentials {:access-key "localCredentialAccessKey"
                     :secret "local-credential-secret"
                     :session-token "local-credential-session-token"}]
    (doseq [[label wrap] [["literal" secret/secret]
                          ["reference" #(secret/ref (constantly %))]
                          ["plain" identity]]]
      (testing label
        (let [id (UUID/randomUUID)
              calls (atom 0)
              spec (merge dynamodb-spec
                          {:backend :dynamodb :id id
                           :table (str "konserve-dynamodb-credentials-" id)
                           :config {:credentials (wrap (:secret credentials))}}
                          (update-vals credentials wrap))
              spec (if (= label "reference")
                     (assoc spec :secret (secret/from-fn #(do (swap! calls inc) (:secret credentials))))
                     spec)]
          (try
            (let [st (store/create-store spec opts)]
              (try
                (k/assoc st :value {:n 42} opts)
                (finally (store/release-store spec st opts))))
            (let [st (store/connect-store spec opts)]
              (try
                (when (= label "reference") (is (= 2 @calls)))
                (is (= {:n 42} (k/get st :value nil opts)))
                (is (secret/credential? (get-in st [:config :credentials])))
                (is (= id (:id (store/store-config st))))
                (doseq [credential (vals credentials)]
                  (is (not (str/includes? (pr-str st) credential))))
                (finally (store/release-store spec st opts))))
            (let [e (try (store/-create-store spec opts) nil (catch Exception e e))]
              (is (str/includes? (or (ex-message e) "") "already exists"))
              (is (= {:table (:table spec) :region (:region spec)} (ex-data e))))
            (finally (store/delete-store spec opts)))
          (let [e (try (store/-connect-store spec opts) nil (catch Exception e e))]
            (is (str/includes? (or (ex-message e) "") "does not exist"))
            (is (= {:table (:table spec) :region (:region spec)} (ex-data e)))
            (doseq [credential (vals credentials)]
              (is (not (str/includes? (pr-str [(ex-message e) (ex-data e)]) credential))))))))))

(deftest dynamodb-client-session-credentials-test
  (let [token "local-credential-session-token"
        spec (assoc dynamodb-spec :session-token (secret/ref (constantly token)))
        other-secret "another-local-credential-secret"]
    (with-open [client (dynamo/dynamodb-client spec)
                other (dynamo/dynamodb-client (assoc spec :secret (secret/secret other-secret)))]
      (let [^AwsCredentialsProvider provider (.credentialsProvider (.serviceClientConfiguration client))
            ^AwsCredentialsProvider other-provider (.credentialsProvider (.serviceClientConfiguration other))
            ^AwsSessionCredentials credentials (.resolveCredentials provider)]
        (is (= token (.sessionToken credentials)))
        (is (= (:secret spec) (.secretAccessKey credentials)))
        (is (= other-secret (.secretAccessKey (.resolveCredentials other-provider))))
        (is (not (identical? client other)))))))

(deftest dynamodb-compliance-sync-test
  (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-sync-test")]
    ;; Clean up first
    (try (store/delete-store spec {:sync? true}) (catch Exception _))
    (Thread/sleep 1000)  ; Wait for table deletion

    ;; Create and test
    (let [st (store/create-store spec {:sync? true})]
      (Thread/sleep 1000)  ; Wait for table to be ready
      (testing "Compliance test with synchronous store"
        (compliance-test st))
      (dynamo/release st {:sync? true})
      (store/delete-store spec {:sync? true}))))

(deftest dynamodb-conditional-write-test
  (testing "the `:expected-revision` contract against DynamoDB Local.

            konserve's shared contract, called rather than restated — a backend
            that restates it drifts."
    (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-cas-test")]
      (try (store/delete-store spec {:sync? true}) (catch Exception _))
      (Thread/sleep 1000)
      (let [st (store/create-store spec {:sync? true})]
        (Thread/sleep 1000)
        (try
          (is (= :global (k/conditional-write-domain st))
              "DynamoDB evaluates the condition atomically with the write")
          (is (k/conditional-dissoc? st) "the contract must not pass by refusing deletes")
          (conditional-write-compliance-test st)
          (finally
            (dynamo/release st {:sync? true})
            (store/delete-store spec {:sync? true})))))))

(deftest dynamodb-conditional-delete-race-test
  (testing "another writer replaces the key after konserve read it for a conditional
            delete and before DynamoDB deletes: the newer value survives. konserve's
            own check has passed by then, so only the condition of the request can
            refuse. The large value is stored as fragments with a manifest."
    (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-delete-race-test"
                      :overflow-write? true)
          _ (try (store/delete-store spec {:sync? true}) (catch Exception _))
          st (store/create-store spec {:sync? true})
          other (store/connect-store spec {:sync? true})
          delete-item-conditional dynamo/delete-item-conditional
          large (apply str (repeat (* 500 1024) "x"))]
      (try
        (doseq [sync? [true false]
                value [:small large]
                [meanwhile actual] [[#(k/assoc other % :newer {:sync? true}) nil]
                                    [#(k/dissoc other % {:sync? true}) k/absent]]
                :let [key [:contested sync? (count (str value)) actual]
                      delete! (fn [rev]
                                (try (let [r (k/dissoc st key {:sync? sync? :expected-revision rev})]
                                       (if sync? r (<!! r)))
                                     (catch Exception e e)))]]
          (k/assoc st key value {:sync? true})
          (let [refusal (with-redefs [dynamo/delete-item-conditional
                                      (fn [& args]
                                        (meanwhile key)
                                        (apply delete-item-conditional args))]
                          (delete! (k/revision st key {:sync? true})))]
            (is (= :konserve/revision-mismatch (:type (ex-data refusal))))
            (is (= actual (:actual (ex-data refusal)))))
          (when-not actual
            (is (= :newer (k/get st key nil {:sync? true})))
            (k/assoc st key value {:sync? true})
            (is (true? (delete! (k/revision st key {:sync? true})))))
          (is (false? (k/exists? st key {:sync? true})))
          (k/assoc st key :again {:sync? true :expected-revision k/absent})
          (is (= :again (k/get st key nil {:sync? true})) "the delete left nothing behind"))
        (finally
          (doseq [s [st other]] (dynamo/release s {:sync? true}))
          (store/delete-store spec {:sync? true}))))))

(deftest dynamodb-concurrent-fenced-counter-test
  (testing "concurrent increments converge when the caller fences and retries, and
            no update is lost.

            The contract alone cannot establish this: single-threaded, konserve's
            own `check-revision!` catches a stale token without the storage ever
            being asked to compare anything — measured on konserve-redis and
            konserve-gcs, where the contract still passed with the condition
            removed. Only a concurrent test tells an honest fence from a claimed
            one."
    (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-conc-test")]
      (try (store/delete-store spec {:sync? true}) (catch Exception _))
      (Thread/sleep 1000)
      (let [init (store/create-store spec {:sync? true})
            _ (Thread/sleep 1000)
            _ (k/assoc-in init [:counter] 0 {:sync? true})
            _ (dynamo/release init {:sync? true})
            threads 4 per-thread 8
            expected (* threads per-thread)
            conflicts (atom 0)
            unexpected (atom [])
            fs (doall
                (for [_ (range threads)]
                  (future
                    (let [st (store/connect-store spec {:sync? true})]
                      (try
                        (dotimes [_ per-thread]
                          (loop [tries 0]
                            (let [rev (k/revision st :counter {:sync? true})
                                  r (try (k/update-in st [:counter] (fnil inc 0)
                                                      {:sync? true :expected-revision rev})
                                         ::ok
                                         (catch Exception e (or (:type (ex-data e)) ::other)))]
                              (cond
                                (= ::ok r) :done
                                (= :konserve/revision-mismatch r)
                                (do (swap! conflicts inc)
                                    (if (< tries 500)
                                      (recur (inc tries))
                                      (swap! unexpected conj :retries-exhausted)))
                                :else (swap! unexpected conj r)))))
                        (finally (dynamo/release st {:sync? true})))))))]
        (doseq [f fs] @f)
        (let [fin (store/connect-store spec {:sync? true})]
          (is (empty? @unexpected) (str "unexpected failures: " (pr-str @unexpected)))
          (is (= expected (k/get-in fin [:counter] nil {:sync? true}))
              "every increment must survive")
          (is (pos? @conflicts)
              (str "the threads must actually have contended (" @conflicts "); "
                   "a run with none shows the fence held but not that it was needed"))
          (dynamo/release fin {:sync? true}))
        (store/delete-store spec {:sync? true})))))

(deftest dynamodb-compliance-async-test
  (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-async-test")]
    ;; Clean up first
    (try (<!! (store/delete-store spec {:sync? false})) (catch Exception _))
    (Thread/sleep 1000)  ; Wait for table deletion

    ;; Create and test
    (let [st (<!! (store/create-store spec {:sync? false}))]
      (Thread/sleep 1000)  ; Wait for table to be ready
      (testing "Compliance test with asynchronous store"
        (compliance-test st))
      (<!! (dynamo/release st {:sync? false}))
      (<!! (store/delete-store spec {:sync? false})))))

(deftest dynamodb-read-miss-safe-marker-test
  (testing "DynamoDB backing implements PReadMissSafe (io-operation skips the -blob-exists? probe on reads)"
    (let [spec (assoc dynamodb-spec :backend :dynamodb :table "konserve-dynamodb-marker-test")]
      (try (store/delete-store spec {:sync? true}) (catch Exception _))
      (Thread/sleep 500)
      (let [st (store/create-store spec {:sync? true})]
        (Thread/sleep 500)
        (is (satisfies? sl/PReadMissSafe (:backing st)))
        (dynamo/release st {:sync? true})
        (store/delete-store spec {:sync? true})))))

(deftest dynamodb-compression-through-store-dispatch-test
  (let [spec (assoc dynamodb-spec :backend :dynamodb
                    :table "konserve-dynamodb-encoding-test")
        compressed (assoc spec :config {:encoding {:compressor {:type :lz4}}})
        value (apply str (repeat 20000 "compressible-value"))]
    (try
      (let [st (store/create-store compressed {:sync? true})]
        (try
          ;; Larger than a normal small item; confirm the public dispatch path
          ;; actually installs compression, including in transactional writes.
          (k/assoc-in st [:single] value {:sync? true})
          (k/multi-assoc st {:multi value} {:sync? true})
          (let [items (.items (dynamo/scan-table (:client (:backing st)) (:table spec)))
                data-items (filter #(contains? % "Header") items)]
            (is (seq data-items))
            (is (every? #(pos? (aget (.asByteArray (.b (get % "Header"))) 2)) data-items)))
          (finally (dynamo/release st {:sync? true}))))
      ;; Reconnect also forwards the encoding settings for new writes.
      (let [st (<!! (store/connect-store compressed {:sync? false}))]
        (try
          (is (= value (k/get st :single nil {:sync? true})))
          (is (= value (k/get st :multi nil {:sync? true})))
          (k/assoc-in st [:reconnected] value {:sync? true})
          (let [items (.items (dynamo/scan-table (:client (:backing st)) (:table spec)))]
            (is (every? #(pos? (aget (.asByteArray (.b (get % "Header"))) 2))
                        (filter #(contains? % "Header") items))))
          (finally (dynamo/release st {:sync? true}))))
      ;; Reading compressed blobs must work without re-specifying compression.
      (let [st (store/connect-store spec {:sync? true})]
        (try
          (is (= value (k/get st :reconnected nil {:sync? true})))
          (finally (dynamo/release st {:sync? true}))))
      (finally (store/delete-store spec {:sync? true})))))

(deftest dynamodb-local-item-size-boundary-test
  (let [spec (assoc dynamodb-spec :backend :dynamodb
                    :table "konserve-dynamodb-size-test")
        st (store/create-store spec {:sync? true})
        client (:client (:backing st))
        item (fn [n]
               (java.util.HashMap.
                {"Key" (-> (software.amazon.awssdk.services.dynamodb.model.AttributeValue/builder)
                           (.s "size") .build)
                 "Value" (-> (software.amazon.awssdk.services.dynamodb.model.AttributeValue/builder)
                             (.b (software.amazon.awssdk.core.SdkBytes/fromByteArray (byte-array n)))
                             .build)}))
        ;; UTF-8 attribute names and key: 3 + 4 + 5 = 12 bytes.
        max-value (- (* 400 1024) 12)]
    (try
      (is (some? (dynamo/put-item client (:table spec) (item max-value))))
      (is (thrown-with-msg? DynamoDbException
                            #"(?i)size"
                            (.putItem client (-> (PutItemRequest/builder)
                                                 (.tableName (:table spec))
                                                 (.item (item (inc max-value)))
                                                 .build))))
      (finally
        (dynamo/release st {:sync? true})
        (store/delete-store spec {:sync? true})))))
