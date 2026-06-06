(ns mycelium.schema-utils
  "Shared schema/key helper functions used by workflow, compose, manifest,
   schema validation, and dev tooling.")

(defn mycelium-key?
  "Returns true for namespaced :mycelium/* keywords."
  [k]
  (and (keyword? k)
       (= "mycelium" (namespace k))))

(defn strip-mycelium-keys
  "Removes :mycelium/* keys from a data map.

   Optionally preserves selected :mycelium/* keys. Non-map inputs return {} to
   match existing call sites that only merge/serialize maps."
  ([data]
   (strip-mycelium-keys data #{}))
  ([data preserved-keys]
   (into {}
         (remove (fn [[k _]]
                   (and (mycelium-key? k)
                        (not (contains? preserved-keys k)))))
         (or data {}))))

(defn get-map-entries
  "Extracts top-level entries from a Malli map schema.

   Handles normalized vector syntax [:map [:k schema] ...] and lite map syntax
   {:k schema}. Returns nil if the schema is not a map schema. Malli property
   maps in vector schemas are skipped because they are not [key schema] entries."
  [schema]
  (cond
    (and (vector? schema) (= :map (first schema)))
    (seq (vec (keep (fn [entry]
                      (when (and (vector? entry) (>= (count entry) 2))
                        (let [[k maybe-props maybe-schema] entry
                              value-schema (if (and (map? maybe-props)
                                                    (some? maybe-schema))
                                             maybe-schema
                                             maybe-props)]
                          [k value-schema])))
                    (rest schema))))

    (map? schema)
    (seq (vec (map (fn [[k v]] [k v]) schema)))))

(defn get-map-keys
  "Extracts top-level keys from a Malli map schema, or nil for non-map schemas."
  [schema]
  (some->> (get-map-entries schema)
           (map first)
           set))

(def join-default-dispatches
  "Default dispatch predicates for join nodes."
  [[:failure (fn [d] (some? (:mycelium/join-error d)))]
   [:done    (fn [d] (not (:mycelium/join-error d)))]])
