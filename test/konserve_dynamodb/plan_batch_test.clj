(ns konserve-dynamodb.plan-batch-test
  "A multi-key write is planned as a whole: values stay inline while every item
   fits DynamoDB's item limit and the batch fits one transaction."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve-dynamodb.layout :as layout])
  (:import [java.util Random]))

(defn- data [n]
  {:header (byte-array [1 2 3]) :meta (byte-array [4 5])
   :value (doto (byte-array n) (->> (.nextBytes (Random. n))))})

(defn- inline? [{:keys [fragments]}] (empty? fragments))

(defn- batch-size [plans]
  (reduce + (map (comp layout/item-size :item) plans)))

(deftest one-large-value-in-a-batch-that-fits-stays-inline
  (testing "63 small values and one of 100 KiB fit one transaction: an even
            4 MiB share per item (64 KiB) refused this batch without overflow"
    (let [kvs (cons ["big" (data (* 100 1024))]
                    (map (fn [i] [(str "small-" i) (data 100)]) (range 63)))]
      (doseq [overflow? [false true]]
        (let [plans (layout/plan-batch kvs overflow?)]
          (is (= 64 (count plans)))
          (is (every? inline? plans) (str "overflow-write? " overflow?)))))))

(deftest a-batch-too-large-for-one-transaction
  (let [kvs (map (fn [i] [(str "k-" i) (data (* 300 1024))]) (range 20))]
    (testing "without overflow writes it is refused"
      (is (= :konserve.dynamodb/overflow-disabled
             (try (layout/plan-batch kvs false) nil
                  (catch Exception e (:type (ex-data e)))))))
    (testing "with overflow writes the largest values move out until it fits"
      (let [plans (layout/plan-batch kvs true)]
        (is (<= (batch-size plans) layout/transaction-limit))
        (is (some inline? plans) "values stay inline while the batch fits")
        (is (not-every? inline? plans))
        (is (every? #(<= (layout/item-size (:item %)) layout/item-limit) plans))))))

(deftest a-value-above-the-item-limit
  (let [kvs [["huge" (data (* 500 1024))] ["small" (data 100)]]]
    (testing "moves out with overflow writes; the rest stays inline"
      (let [[huge small] (layout/plan-batch kvs true)]
        (is (not (inline? huge)))
        (is (inline? small))))
    (testing "is refused without them"
      (is (= :konserve.dynamodb/overflow-disabled
             (try (layout/plan-batch kvs false) nil
                  (catch Exception e (:type (ex-data e)))))))))

(deftest manifests-of-long-keys-are-budgeted
  (testing "a moved-out value's manifest carries its key: long keys count
            against the transaction too, and the planned total is checked"
    (let [long-key (fn [i] (str (apply str (repeat 2000 \k)) "-" i))
          kvs (map (fn [i] [(long-key i) (data (* 380 1024))]) (range 12))
          plans (layout/plan-batch kvs true)]
      (is (<= (batch-size plans) layout/transaction-limit)))))
