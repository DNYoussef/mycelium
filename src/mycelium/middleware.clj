(ns mycelium.middleware
  "Ring middleware and handlers for bridging HTTP requests to Mycelium workflows."
  (:require [malli.core :as m]
            [maestro.core :as fsm]
            [promesa.core :as p]))

(defn html-response
  "Standard HTML response from workflow result. Extracts :html key."
  [result]
  (if (:html result)
    {:status  200
     :headers {"Content-Type" "text/html; charset=utf-8"}
     :body    (:html result)}
    {:status  500
     :headers {"Content-Type" "text/plain"}
     :body    "Workflow produced no :html key"}))

(def ^:private default-max-input-bytes (* 1024 1024))

(defn- parse-long-safe
  [s]
  (try
    (when (some? s)
      (Long/parseLong (str s)))
    (catch NumberFormatException _
      nil)))

(defn- request-body-size
  [{:keys [body]}]
  (cond
    (string? body) (alength (.getBytes body "UTF-8"))
    (instance? (Class/forName "[B") body) (alength body)
    :else nil))

(defn- request-size-bytes
  [request]
  (or (parse-long-safe (get-in request [:headers "content-length"]))
      (request-body-size request)))

(defn- unknown-body-size?
  [{:keys [body] :as request}]
  (and (some? body)
       (nil? (parse-long-safe (get-in request [:headers "content-length"])))
       (nil? (request-body-size request))))

(defn- request-too-large?
  [request max-input-bytes]
  (when max-input-bytes
    (if (unknown-body-size? request)
      true
      (when-let [n (request-size-bytes request)]
        (> n max-input-bytes)))))

(defn- too-large-response
  []
  {:status 413
   :headers {"Content-Type" "text/plain"}
   :body "Request entity too large"})

(defn- sanitize-explain-errors
  [errors]
  (mapv #(dissoc % :value) errors))

(defn- input-validation-error
  [input-schema-raw explanation]
  {:schema input-schema-raw
   :errors (sanitize-explain-errors (:errors explanation))
   :data-redacted true})

(defn- run-compiled
  "Runs a pre-compiled workflow. Inlined to avoid cyclic dependency on mycelium.core."
  [{:keys [compiled-fsm input-schema-raw input-schema-compiled]} resources initial-data]
  (if-let [input-error (when input-schema-compiled
                         (when-let [explanation (m/explain input-schema-compiled initial-data)]
                           (input-validation-error input-schema-raw explanation)))]
    {:mycelium/input-error input-error}
    (let [result (fsm/run compiled-fsm resources {:data initial-data})]
      (if (p/promise? result) @result result))))

(defn workflow-handler
  "Creates a Ring handler from a pre-compiled workflow.
   Options:
     :resources — resources map or (fn [request] resources-map)
     :input-fn  — (fn [request] initial-data), default: (fn [req] {:http-request req})
     :output-fn — (fn [workflow-result] ring-response), default: html-response"
  [compiled {:keys [resources input-fn output-fn max-input-bytes]
             :or   {input-fn  (fn [req] {:http-request req})
                    output-fn html-response
                    max-input-bytes default-max-input-bytes}}]
  (let [resources-fn (if (fn? resources) resources (constantly resources))]
    (fn [request]
      (if (request-too-large? request max-input-bytes)
        (too-large-response)
        (let [res    (resources-fn request)
              input  (input-fn request)
              result (run-compiled compiled res input)]
          (if (:mycelium/input-error result)
            {:status  400
             :headers {"Content-Type" "text/plain"}
             :body    "Input validation failed"}
            (output-fn result)))))))

(defn wrap-workflow
  "Ring middleware that runs a pre-compiled workflow for each request.
   Options:
     :compiled  — pre-compiled workflow (from myc/pre-compile)
     :resources — resources map or (fn [request] resources-map)
     :input-fn  — (fn [request] initial-data), default: (fn [req] {:http-request req})
     :output-fn — (fn [workflow-result] ring-response), default: html-response"
  [handler {:keys [compiled match-fn] :or {match-fn (constantly true)} :as opts}]
  (let [wf-handler (workflow-handler compiled (dissoc opts :compiled))]
    (fn [request]
      (if (match-fn request)
        (wf-handler request)
        (handler request)))))
