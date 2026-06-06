(ns mycelium.workflow.compiler
  "Workflow compilation assembly for mycelium.workflow.

   This namespace keeps the public mycelium.workflow API small while separating
   the compile-time construction phases from validation and runtime helpers."
  (:require [clojure.string :as str]
            [maestro.core :as fsm]
            [mycelium.cell :as cell]
            [mycelium.resilience :as resilience]
            [mycelium.schema :as schema]
            [mycelium.schema-utils :as schema-utils]))

(def ^:private preserved-mycelium-keys
  "Mycelium keys that survive key propagation."
  #{:mycelium/warnings})

(defn- glob-match?
  "Simple glob matching: supports * as a wildcard for a single path segment."
  [pattern s]
  (let [regex-str (-> pattern
                      (str/replace "." "\\.")
                      (str/replace "*" "[^/]*"))
        regex (re-pattern (str "^" regex-str "$"))]
    (some? (re-matches regex s))))

(defn- match-scope
  "Checks if a cell matches an interceptor scope."
  [scope cell-name cell-id]
  (cond
    (= scope :all)
    true

    (and (map? scope) (:id-match scope))
    (glob-match? (:id-match scope) (str (namespace cell-id) "/" (name cell-id)))

    (and (map? scope) (:cells scope))
    (contains? (set (:cells scope)) cell-name)

    :else false))

(defn- wrap-handler-with-propagation
  "Wraps a cell handler so input keys automatically propagate to output."
  [handler]
  (fn
    ([resources data]
     (let [result (handler resources data)]
       (merge (schema-utils/strip-mycelium-keys data preserved-mycelium-keys) result)))
    ([resources data callback error-callback]
     (handler resources data
              (fn [result]
                (callback (merge (schema-utils/strip-mycelium-keys data preserved-mycelium-keys)
                                 result)))
              error-callback))))

(defn- wrap-handler-with-params
  "Wraps a cell handler to inject :mycelium/params into data before invocation."
  [handler params]
  (fn
    ([resources data]
     (handler resources (assoc data :mycelium/params params)))
    ([resources data callback error-callback]
     (handler resources (assoc data :mycelium/params params) callback error-callback))))

(defn- apply-interceptor-fns [data fns]
  (reduce #(%2 %1) data fns))

(defn- wrap-handler-with-interceptors
  "Wraps a cell handler with matching workflow-level interceptors."
  [handler matching-interceptors]
  (if (empty? matching-interceptors)
    handler
    (let [pres  (seq (keep :pre matching-interceptors))
          posts (seq (keep :post matching-interceptors))]
      (fn
        ([resources data]
         (let [data'   (if pres (apply-interceptor-fns data pres) data)
               result  (handler resources data')
               result' (if posts (apply-interceptor-fns result posts) result)]
           result'))
        ([resources data callback error-callback]
         (let [data' (if pres (apply-interceptor-fns data pres) data)]
           (handler resources data'
                    (fn [result]
                      (callback (if posts (apply-interceptor-fns result posts) result)))
                    error-callback)))))))

(defn- apply-workflow-interceptors
  "For each cell, finds matching interceptors and wraps the handler."
  [state->cell cells-map interceptors resolve-state-id]
  (if (empty? interceptors)
    state->cell
    (reduce (fn [acc [state-id cell]]
              (let [cell-name (some (fn [[cname _]]
                                      (when (= (resolve-state-id cname) state-id)
                                        cname))
                                    cells-map)
                    cell-id   (:id cell)
                    matching  (filterv #(match-scope (:scope %) cell-name cell-id) interceptors)]
                (if (seq matching)
                  (assoc acc state-id
                         (update cell :handler wrap-handler-with-interceptors matching))
                  acc)))
            state->cell
            state->cell)))

(defn- build-edge-targets
  "Builds reverse edge lookup for the schema post-interceptor."
  [edges resolve-state-id]
  (into {}
        (keep (fn [[cell-name edge-def]]
                (when (map? edge-def)
                  [(resolve-state-id cell-name)
                   (into {}
                         (map (fn [[label target]]
                                [(resolve-state-id target) label]))
                         edge-def)])))
        edges))

(defn- expand-error-group-routing
  "Expands error-group edges and dispatches once validation has accepted the workflow."
  [{:keys [edges dispatches error-groups]} {:keys [expand-error-group-edges
                                                   inject-error-group-dispatches]}]
  (let [error-groups   (or error-groups {})
        expanded-edges (if (seq error-groups)
                         (expand-error-group-edges edges error-groups)
                         edges)]
    {:error-groups error-groups
     :edges        expanded-edges
     :dispatches   (if (seq error-groups)
                     (inject-error-group-dispatches dispatches error-groups expanded-edges)
                     dispatches)}))

(defn- build-effective-dispatches
  [dispatches edges joins-map cell-ids timeouts-map {:keys [inject-timeout-dispatches
                                                            inject-default-dispatches
                                                            compute-join-dispatches
                                                            merge-default-dispatches]}]
  (let [with-timeouts   (inject-timeout-dispatches dispatches timeouts-map edges)
        with-defaults   (inject-default-dispatches with-timeouts edges)
        join-dispatches (compute-join-dispatches joins-map edges)]
    (merge (merge-default-dispatches with-defaults edges cell-ids)
           join-dispatches)))

(defn- base-state->cell
  [cell-ids join-members resolve-state-id]
  (into {}
        (keep (fn [[cell-name cell-id]]
                (when-not (contains? join-members cell-name)
                  [(resolve-state-id cell-name)
                   (cell/get-cell! cell-id)])))
        cell-ids))

(defn- join-cell-specs
  [joins-map cell-ids {:keys [resolve-state-id build-join-handler build-join-input-schema]}]
  (into {}
        (map (fn [[join-name join-def]]
               (let [handler   (build-join-handler join-name join-def cell-ids)
                     in-schema (build-join-input-schema join-def cell-ids)]
                 [(resolve-state-id join-name)
                  {:id       (keyword "mycelium.join" (name join-name))
                   :handler  handler
                   :schema   {:input  in-schema
                              :output :map}
                   :default-dispatches schema-utils/join-default-dispatches}])))
        joins-map))

(defn- apply-params
  [state->cell cell-params resolve-state-id]
  (reduce (fn [acc [cell-name params]]
            (let [state-id (resolve-state-id cell-name)]
              (if-let [cell (get acc state-id)]
                (assoc acc state-id
                       (update cell :handler wrap-handler-with-params params))
                acc)))
          state->cell
          cell-params))

(defn- apply-resilience-policies
  [state->cell resilience-map resolve-state-id]
  (if (seq resilience-map)
    (reduce (fn [acc [cell-name policies]]
              (let [state-id (resolve-state-id cell-name)]
                (if-let [cell (get acc state-id)]
                  (assoc acc state-id
                         (update cell :handler
                                 resilience/wrap-handler cell-name policies
                                 {:async? (:async? cell)}))
                  acc)))
            state->cell
            resilience-map)
    state->cell))

(defn- apply-propagation
  [state->cell opts]
  (if (not (false? (:propagate-keys? opts)))
    (into {} (map (fn [[state-id cell]]
                    [state-id (update cell :handler wrap-handler-with-propagation)]))
          state->cell)
    state->cell))

(defn- prepare-state->cell
  [base-state->cell cell-params workflow opts cell-ids
   {:keys [resolve-state-id apply-graph-timeouts apply-error-group-wrapping] :as deps}
   timeouts-map error-groups]
  (-> base-state->cell
      schema/pre-compile-schemas
      (apply-params cell-params resolve-state-id)
      (apply-resilience-policies (:resilience workflow) resolve-state-id)
      (apply-graph-timeouts timeouts-map)
      (apply-error-group-wrapping error-groups)
      (apply-workflow-interceptors cell-ids (:interceptors workflow) resolve-state-id)
      (apply-propagation opts)))

(defn- state->names
  [cell-ids joins-map resolve-state-id]
  (merge
   (into {}
         (map (fn [[cell-name _]]
                [(resolve-state-id cell-name) cell-name]))
         cell-ids)
   (into {}
         (map (fn [[join-name _]]
                [(resolve-state-id join-name) join-name]))
         joins-map)))

(defn- build-fsm-cell-states
  [cell-ids join-members state->cell edges effective-dispatches
   {:keys [resolve-state-id compile-edges]}]
  (into {}
        (keep (fn [[cell-name _cell-id]]
                (when-not (contains? join-members cell-name)
                  (let [state-id     (resolve-state-id cell-name)
                        cell         (get state->cell state-id)
                        edge-def     (get edges cell-name)
                        dispatch-vec (get effective-dispatches cell-name)]
                    [state-id
                     (merge
                      {:handler    (:handler cell)
                       :dispatches (compile-edges edge-def dispatch-vec)}
                      (when (:async? cell)
                        {:async? true}))]))))
        cell-ids))

(defn- build-fsm-join-states
  [joins-map state->cell edges effective-dispatches
   {:keys [resolve-state-id compile-edges]}]
  (into {}
        (map (fn [[join-name _join-def]]
               (let [state-id     (resolve-state-id join-name)
                     join-cell    (get state->cell state-id)
                     edge-def     (get edges join-name)
                     dispatch-vec (get effective-dispatches join-name)]
                 [state-id
                  {:handler    (:handler join-cell)
                   :dispatches (compile-edges edge-def dispatch-vec)}])))
        joins-map))

(defn- schema-hooks
  [opts state->cell state->edge-targets state->names transform-maps]
  (let [schema-opts (-> (select-keys opts [:coerce? :on-trace :validate])
                        (assoc :state->names state->names)
                        (cond->
                         transform-maps (assoc :input-transforms  (:input transform-maps)
                                               :output-transforms (:output transform-maps))))
        schema-pre  (schema/make-pre-interceptor state->cell schema-opts)
        schema-post (schema/make-post-interceptor state->cell state->edge-targets state->names schema-opts)
        pre         (if-let [custom-pre (:pre opts)]
                      (fn [fsm-state resources]
                        (-> (schema-pre fsm-state resources)
                            (custom-pre resources)))
                      schema-pre)
        post        (if-let [custom-post (:post opts)]
                      (fn [fsm-state resources]
                        (-> (schema-post fsm-state resources)
                            (custom-post resources)))
                      schema-post)]
    {:pre pre :post post}))

(defn compile-workflow
  "Compiles a workflow definition using workflow.clj validation/runtime helpers."
  [raw-workflow opts {:keys [expand-pipeline validate-workflow cells->ids cells->params
                             build-transform-maps resolve-state-id] :as deps}]
  (let [workflow (expand-pipeline raw-workflow)]
    (validate-workflow workflow)
    (let [{:keys [cells joins]} workflow
          {:keys [edges dispatches error-groups]} (expand-error-group-routing workflow deps)
          cell-ids        (cells->ids cells)
          cell-params     (cells->params cells)
          joins-map       (or joins {})
          join-members    (set (mapcat :cells (vals joins-map)))
          timeouts-map    (or (:timeouts workflow) {})
          effective-dispatches (build-effective-dispatches dispatches edges joins-map
                                                            cell-ids timeouts-map deps)
          state->cell     (merge (base-state->cell cell-ids join-members resolve-state-id)
                                 (join-cell-specs joins-map cell-ids deps))
          state->cell     (prepare-state->cell state->cell cell-params workflow opts
                                                cell-ids deps timeouts-map error-groups)
          state->edge-targets (build-edge-targets edges resolve-state-id)
          state->names    (state->names cell-ids joins-map resolve-state-id)
          fsm-states      (merge (build-fsm-cell-states cell-ids join-members state->cell
                                                         edges effective-dispatches deps)
                                 (build-fsm-join-states joins-map state->cell
                                                        edges effective-dispatches deps))
          transform-maps  (when-let [transforms (:transforms workflow)]
                            (build-transform-maps transforms edges))
          {:keys [pre post]} (schema-hooks opts state->cell state->edge-targets
                                           state->names transform-maps)
          spec           {:fsm  (merge fsm-states
                                       (when-let [on-error (:on-error opts)]
                                         {::fsm/error {:handler on-error}})
                                       (when-let [on-end (:on-end opts)]
                                         {::fsm/end {:handler on-end}}))
                          :opts {:pre  pre
                                 :post post}}
          analysis       (fsm/analyze spec)]
      (when (seq (:no-path-to-end analysis))
        (let [names (mapv #(get state->names % %) (:no-path-to-end analysis))]
          (throw (ex-info (str "States with no path to end: " names)
                          {:no-path-to-end names :analysis analysis}))))
      (fsm/compile spec))))
