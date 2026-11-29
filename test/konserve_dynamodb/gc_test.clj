(ns konserve-dynamodb.gc-test
  "Key pages, native batch deletion and paged `konserve.gc/sweep!` against
   DynamoDB Local (docker-compose up -d, or docker run -p 8000:8000
   amazon/dynamodb-local)."
  (:require [clojure.core.async :as a :refer [<!!]]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.store :as store]
            [konserve.utils :as utils]
            [konserve.impl.storage-layout :as sl]
            [konserve-dynamodb.core :as dynamo]
            [konserve-dynamodb.layout :as layout])
  (:import [java.util UUID]))

(def sync-opts {:sync? true})

(defn- with-store [extra f]
  (let [spec (merge {:backend :dynamodb :endpoint "http://localhost:8000"
                     :region "us-west-2" :access-key "dummy" :secret "dummy"
                     :id (UUID/randomUUID)
                     :table (str "gc-test-" (UUID/randomUUID))}
                    extra)
        st (store/create-store spec sync-opts)]
    (try (f st)
         (finally (dynamo/release st sync-opts)
                  (store/delete-store spec sync-opts)))))

(defn- all-pages
  "Every page of the backing, sync or async."
  [backing limit sync?]
  (loop [cursor nil pages []]
    (let [env {:sync? sync? :limit limit}
          page (if sync?
                 (sl/-key-page-blobs backing cursor env)
                 (<!! (sl/-key-page-blobs backing cursor env)))
          pages (conj pages page)]
      (when (instance? Throwable page) (throw page))
      (if (:cursor page) (recur (:cursor page) pages) pages))))

(deftest key-pages-enumerate-what-keys-returns
  (with-store {:consistent-read? true :overflow-write? true}
    (fn [st]
      (let [backing (:backing st)]
        (testing "an empty store is one terminal, empty page"
          (is (= [{:keys [] :cursor nil}] (all-pages backing 5 true))))
        (doseq [i (range 23)] (k/assoc st (keyword (str "key" i)) i sync-opts))
        ;; An overflowing value: its fragment items are internal to the layout
        ;; and must not be listed, as -keys does not list them.
        (k/assoc st :big (byte-array (* 700 1024)) sync-opts)
        (let [physical (set (sl/-keys backing sync-opts))]
          (is (= 24 (count physical)))
          (doseq [sync? [true false]]
            (testing (str "sync? " sync?)
              (let [pages (all-pages backing 5 sync?)
                    listed (mapcat :keys pages)]
                (is (< 5 (count pages)) "several pages")
                (is (every? #(<= (count (:keys %)) 5) pages) "each within the limit")
                (is (nil? (:cursor (peek pages))) "the scan ends")
                (is (= (count listed) (count (set listed))) "no key repeats")
                (is (= physical (set listed)) "pages list exactly the keys -keys lists")
                (is (not-any? layout/fragment-key? listed))))))
        (testing "through the store, pages carry logical key metadata"
          (is (k/paged-keys? st))
          (let [keys (loop [cursor nil acc []]
                       (let [{:keys [keys cursor]} (k/key-page st cursor (assoc sync-opts :limit 4))
                             acc (into acc keys)]
                         (if cursor (recur cursor acc) acc)))]
            (is (= (set (map :key (k/keys st sync-opts))) (set (map :key keys))))))))))

(deftest native-batch-delete
  (with-store {:consistent-read? true}
    (fn [st]
      (let [backing (:backing st)]
        (doseq [i (range 60)] (k/assoc st (keyword (str "key" i)) i sync-opts))
        (let [present (vec (sl/-keys backing sync-opts))
              missing ["never-written-1.ksv" "never-written-2.ksv"]
              doomed (into (subvec present 0 55) missing)]
          (testing "deleted and missing keys are both deleted; more than one request"
            (is (= {:deleted (set doomed) :failed {}}
                   (sl/-batch-delete-blobs backing doomed sync-opts)))
            (is (= (set (subvec present 55)) (set (sl/-keys backing sync-opts)))))
          (testing "async, and idempotent"
            (is (= {:deleted (set doomed) :failed {}}
                   (<!! (sl/-batch-delete-blobs backing doomed {:sync? false}))))))
        (testing "k/batch-dissoc uses it"
          (is (k/batch-delete-capable? st))
          (let [ks (mapv :key (k/keys st sync-opts))]
            (is (= 5 (count ks)))
            (is (= (set ks) (k/batch-dissoc st ks sync-opts)))
            (is (empty? (k/keys st sync-opts)))))))))

(deftest multi-dissoc-reports-and-deletes-every-key
  (with-store {}
    (fn [st]
      (k/assoc st :a 1 sync-opts)
      (k/assoc st :b 2 sync-opts)
      (is (= {:a true :b true :never false} (k/multi-dissoc st [:a :b :never] sync-opts)))
      (is (empty? (k/keys st sync-opts))))))

(defn- sweep-test [sync?]
  (with-store {:consistent-read? true}
    (fn [st]
      (let [backing (:backing st)
            live (set (map #(keyword (str "live" %)) (range 7)))
            dead (set (map #(keyword (str "dead" %)) (range 13)))
            _ (doseq [key (concat live dead)] (k/assoc st key 1 sync-opts))
            _ (Thread/sleep 10)
            cutoff (utils/now)
            _ (Thread/sleep 10)
            young :young
            _ (k/assoc st young 1 sync-opts)
            pages (atom 0)
            scan-key-page dynamo/scan-key-page
            batch-delete-items! dynamo/batch-delete-items!
            batch-deletes (atom 0)
            deleted (with-redefs [;; -keys pages through scan-table: a full listing fails.
                                  dynamo/scan-table (fn [& _] (throw (ex-info "full listing" {})))
                                  dynamo/scan-key-page (fn [& args] (swap! pages inc) (apply scan-key-page args))
                                  dynamo/batch-delete-items! (fn [& args] (swap! batch-deletes inc) (apply batch-delete-items! args))]
                      (if sync?
                        (gc/sweep! st live cutoff 4 {:sync? true :page-size 3})
                        (let [r (<!! (gc/sweep! st live cutoff 4 {:page-size 3}))]
                          (when (instance? Throwable r) (throw r))
                          r)))]
        (is (= dead deleted) "exactly the unreachable keys older than the cutoff")
        (is (<= 7 @pages) "21 keys at 3 per page")
        (is (pos? @batch-deletes) "deleted through the native batch")
        (is (= (conj live young) (set (map :key (k/keys st sync-opts)))))
        (is (= (count (conj live young)) (count (sl/-keys backing sync-opts))))))))

(deftest sweep-pages-and-batch-deletes
  (testing "sync" (sweep-test true))
  (testing "async" (sweep-test false)))
