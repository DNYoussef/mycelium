(ns mycelium.phase3-runtime-test
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [mycelium.cell :as cell]
            [mycelium.core :as myc]
            [mycelium.manifest :as manifest]
            [mycelium.middleware :as mw]
            [mycelium.store :as store]
            [mycelium.workflow :as wf]))

(use-fixtures :each (fn [f] (cell/clear-registry!) (f)))

(defn- register-basic-cell!
  [id]
  (defmethod cell/cell-spec id [_]
    {:id id
     :handler (fn [_ data] (assoc data :ran true))
     :schema {:input [:map] :output [:map [:ran :boolean]]}}))

(deftest run-compiled-runtime-opts-fail-loudly-test
  (testing "4-arity run-compiled does not silently ignore non-empty opts"
    (register-basic-cell! :phase3/basic)
    (let [compiled (myc/pre-compile
                     {:cells {:start :phase3/basic}
                      :edges {:start :end}})]
      (is (= true (:ran (myc/run-compiled compiled {} {} {}))))
      (is (thrown-with-msg? Exception #"run-compiled.*per-run opts"
            (myc/run-compiled compiled {} {} {:coerce? true})))
      (is (thrown-with-msg? Exception #"run-compiled-async.*per-run opts"
            (myc/run-compiled-async compiled {} {} {:coerce? true}))))))

(deftest run-compiled-async-extracts-halt-result-like-sync-test
  (testing "async precompiled halt returns visible data, not raw FSM state"
    (defmethod cell/cell-spec :phase3/halt [_]
      {:id :phase3/halt
       :handler (fn [_ data] (assoc data :seen true :mycelium/halt true))
       :schema {:input [:map] :output [:map [:seen :boolean]]}})
    (let [compiled (myc/pre-compile
                     {:cells {:start :phase3/halt}
                      :edges {:start :end}})
          result @(myc/run-compiled-async compiled {} {})]
      (is (true? (:seen result)))
      (is (some? (:mycelium/halt result)))
      (is (some? (:mycelium/resume result)))
      (is (not (contains? result :data)))
      (is (not (contains? result :current-state-id))))))

(deftest wrap-workflow-falls-through-when-match-fn-declines-test
  (testing "wrap-workflow composes as Ring middleware for non-matching requests"
    (defmethod cell/cell-spec :phase3/render [_]
      {:id :phase3/render
       :handler (fn [_ data] (assoc data :html (str "<p>" (:uri (:http-request data)) "</p>")))
       :schema {:input [:map] :output [:map [:html :string]]}})
    (let [compiled (myc/pre-compile
                     {:cells {:start :phase3/render}
                      :edges {:start :end}})
          fallback-called? (atom false)
          fallback (fn [_]
                     (reset! fallback-called? true)
                     {:status 404 :body "fallback"})
          handler (mw/wrap-workflow fallback
                    {:compiled compiled
                     :resources {}
                     :match-fn #(= "/workflow" (:uri %))})]
      (is (= 200 (:status (handler {:uri "/workflow"}))))
      (is (= {:status 404 :body "fallback"} (handler {:uri "/other"})))
      (is (true? @fallback-called?)))))

(deftest parallel-join-members-have-per-future-timeout-test
  (testing "a blocking sync join member becomes a join error instead of hanging the join"
    (defmethod cell/cell-spec :phase3/start [_]
      {:id :phase3/start
       :handler (fn [_ data] (assoc data :x 1))
       :schema {:input [:map] :output [:map [:x :int]]}})
    (defmethod cell/cell-spec :phase3/slow [_]
      {:id :phase3/slow
       :handler (fn [_ data]
                  (Thread/sleep 500)
                  (assoc data :slow true))
       :schema {:input [:map [:x :int]] :output [:map [:slow :boolean]]}})
    (defmethod cell/cell-spec :phase3/fast [_]
      {:id :phase3/fast
       :handler (fn [_ data] (assoc data :fast true))
       :schema {:input [:map [:x :int]] :output [:map [:fast :boolean]]}})
    (defmethod cell/cell-spec :phase3/join-error [_]
      {:id :phase3/join-error
       :handler (fn [_ data]
                  (assoc data
                         :handled-join-error true
                         :join-error-count (count (:mycelium/join-error data))))
       :schema {:input [:map] :output [:map [:handled-join-error :boolean]
                                       [:join-error-count :int]]}})
    (let [started (System/currentTimeMillis)
          result (myc/run-workflow
                   {:cells {:start :phase3/start
                            :slow :phase3/slow
                            :fast :phase3/fast
                            :error :phase3/join-error}
                    :joins {:both {:cells [:slow :fast]
                                   :strategy :parallel
                                   :timeout-ms 50}}
                    :edges {:start :both
                            :both {:done :end :failure :error}
                            :error :end}}
                   {} {})
          elapsed (- (System/currentTimeMillis) started)]
      (is (< elapsed 300))
      (is (true? (:handled-join-error result)))
      (let [join-entry (->> (get-in result [:data :mycelium/trace])
                            (filter #(= :both (:cell %)))
                            first)
            slow-trace (->> (:join-traces join-entry)
                            (filter #(= :slow (:cell %)))
                            first)]
        (is (= :failure (:transition join-entry)))
        (is (= :error (:status slow-trace)))
        (is (re-find #"timed out" (:error slow-trace)))))))

(deftest schema-chain-diamond-convergence-deduplicates-identical-state-test
  (testing "diamond convergence does not emit duplicate errors for the same cell and available keys"
    (doseq [id [:phase3/diamond-start :phase3/diamond-left :phase3/diamond-right]]
      (defmethod cell/cell-spec id [_]
        {:id id
         :handler (fn [_ data] data)
         :schema {:input [:map] :output [:map]}}))
    (defmethod cell/cell-spec :phase3/diamond-join [_]
      {:id :phase3/diamond-join
       :handler (fn [_ data] data)
       :schema {:input [:map [:needed :int]] :output [:map]}})
    (try
      (wf/compile-workflow
       {:cells {:start :phase3/diamond-start
                :left :phase3/diamond-left
                :right :phase3/diamond-right
                :join :phase3/diamond-join}
        :edges {:start {:left :left :right :right}
                :left :join
                :right :join
                :join :end}
        :dispatches {:start [[:left (constantly true)]
                             [:right (constantly true)]]}})
      (is false "compile-workflow should reject the missing :needed key")
      (catch clojure.lang.ExceptionInfo e
        (let [errors (:errors (ex-data e))]
          (is (= 1 (count errors)))
          (is (= :join (:cell-name (first errors)))))))))

(deftest manifest-workflow-stub-requires-doc-test
  (testing "manifest->workflow cannot register undocumented stubs by bypassing defcell"
    (is (thrown-with-msg? Exception #":doc"
          (manifest/manifest->workflow
           {:id :phase3/manifest
            :cells {:start {:id :phase3/manifest-start
                            :schema {:input [:map] :output [:map]}}}
            :edges {:start :end}})))))

(deftest run-with-store-fails-on-error-result-map-test
  (testing "run-with-store does not treat workflow error maps as successful completions"
    (register-basic-cell! :phase3/store-basic)
    (let [compiled (myc/pre-compile
                     {:input-schema [:map [:required :string]]
                      :cells {:start :phase3/store-basic}
                      :edges {:start :end}})
          s (store/memory-store)]
      (is (thrown-with-msg? Exception #"error result"
            (store/run-with-store compiled {} {:wrong "shape"} s)))
      (is (empty? (store/list-workflows s))))))

(deftest promesa-is-declared-as-direct-dependency-test
  (testing "promesa is not only available transitively through maestro"
    (let [deps (edn/read-string (slurp "deps.edn"))]
      (is (= {:mvn/version "11.0.678"}
             (get-in deps [:deps 'funcool/promesa]))))))
