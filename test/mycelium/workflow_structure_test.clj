(ns mycelium.workflow-structure-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]))

(defn- source-lines [path]
  (str/split-lines (slurp (io/file path))))

(defn- lines-from-defn [path defn-name]
  (let [lines (source-lines path)
        start (first (keep-indexed (fn [idx line]
                                     (when (str/includes? line (str "(defn " defn-name))
                                       idx))
                                   lines))]
    (when start
      (- (count lines) start))))

(deftest workflow-compile-assembly-is-split-test
  (testing "workflow.clj keeps the public API but no longer owns the long compiler body"
    (let [workflow-lines (source-lines "src/mycelium/workflow.clj")
          compile-lines  (lines-from-defn "src/mycelium/workflow.clj" "compile-workflow")
          workflow-text  (str/join "\n" workflow-lines)]
      (is (< (count workflow-lines) 1150))
      (is (< compile-lines 25))
      (is (str/includes? workflow-text "mycelium.workflow.compiler"))
      (is (not (str/includes? workflow-text "schema/make-pre-interceptor")))
      (is (not (str/includes? workflow-text "fsm/analyze spec")))))
  (testing "the compiler namespace owns named compile phases"
    (let [compiler-text (slurp (io/file "src/mycelium/workflow/compiler.clj"))]
      (is (str/includes? compiler-text "(defn- build-effective-dispatches"))
      (is (str/includes? compiler-text "(defn- prepare-state->cell"))
      (is (str/includes? compiler-text "(defn- build-fsm-cell-states"))
      (is (str/includes? compiler-text "(defn compile-workflow")))))
