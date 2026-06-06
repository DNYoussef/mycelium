(ns mycelium.schema-utils-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [mycelium.schema-utils :as schema-utils]))

(defn- clj-source-files []
  (->> (file-seq (io/file "src/mycelium"))
       (filter #(.isFile %))
       (filter #(str/ends-with? (.getName %) ".clj"))))

(defn- files-defining [pattern]
  (->> (clj-source-files)
       (keep (fn [file]
               (when (re-find pattern (slurp file))
                 (.getPath file))))
       set))

(deftest shared-schema-helper-behavior-test
  (testing "map schema helpers support vector and lite map schemas"
    (is (= #{:a :b}
           (schema-utils/get-map-keys [:map
                                       {:closed true}
                                       [:a :int]
                                       [:b {:optional true} :string]])))
    (is (= #{[:a :int] [:b :string]}
           (set (schema-utils/get-map-entries [:map
                                               {:closed true}
                                               [:a :int]
                                               [:b {:optional true} :string]]))))
    (is (= #{[:a :int] [:b :string]}
           (set (schema-utils/get-map-entries {:a :int :b :string})))))
  (testing "mycelium metadata stripping preserves explicitly allowed keys"
    (is (= {:payload 42 :mycelium/warnings [:warn]}
           (schema-utils/strip-mycelium-keys
            {:payload 42
             :mycelium/join-error "boom"
             :mycelium/warnings [:warn]}
            #{:mycelium/warnings}))))
  (testing "join defaults remain shared and behaviorally stable"
    (let [dispatches (into {} schema-utils/join-default-dispatches)]
      (is (= #{:failure :done} (set (keys dispatches))))
      (is (true? ((:failure dispatches) {:mycelium/join-error "boom"})))
      (is (false? ((:done dispatches) {:mycelium/join-error "boom"})))
      (is (true? ((:done dispatches) {:result 1}))))))

(deftest shared-schema-helpers-have-one-owner-test
  (testing "workflow schema helpers are defined only in schema_utils.clj"
    (let [owner (str (io/file "src/mycelium/schema_utils.clj"))]
      (is (= #{owner} (files-defining #"\(defn\s+strip-mycelium-keys")))
      (is (= #{owner} (files-defining #"\(defn\s+get-map-entries")))
      (is (= #{owner} (files-defining #"\(defn\s+get-map-keys")))
      (is (= #{owner} (files-defining #"\(def\s+join-default-dispatches"))))))
