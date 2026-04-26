;; taken from "Clojure for the Brave and True" p. 235
(ns concurrently-clojuring.core
  (:gen-class)
  (:require
   [clojure.core.async
             :refer [<! <!! >! chan close! go go-loop into]]))

(import java.lang.Thread)

;; Idea is that we can have a simulation of a grocery store or a restaurant or
;; an airport line or something like that (just generally something where you
;; have a pool of growing “stuff” that you need to do some “work” on; this is
;; known as a producer consumer problem).
;; - The cashiers will be the consumers, the customers will be the producers,
;;   and the line for the registers will be what will hold the work. 
;; - Cashiers will “consume” from the work queue by accepting a customer and
;;   checking them out with their items. 
;; - A customer will have a certain list of items, and each item will have a
;;   variable processing time
;; - We can have the types, the customers, the item list of each customer, and
;;   the shared queue already pre-typed before our demo, and then the live
;;   coding part can be to write the part to concurrently process the customer
;;   line. We can also modify the parameters to show that the concurrent way
;;   scales better. The way that we can illustrate that is to time the
;;   single-threaded version of main and then the concurrent version of main as
;;   well.

;;; CUSTOM TYPES: defined via records, these are ways to bundle data together like a struct
(defrecord GroceryItem [item-name cost process-time-ms])
(defrecord Customer [name bill cart])
(defrecord Cashier [name customers-serviced])

;;; GLOBALS: these are constants that change settings for the program
(def customer-limit 30)
(def item-limit 5)
(def name-opts
  {:first-opts ["John" "Sally" "Sue" "Levell" "Don" "Mark" "Micheal" "Miguel" "Lalo"
                "Leo" "Randle" "Giovanni" "Giuseppe" "Edoardo" "Vittorio" "Angel" "Dio"
                "Eren" "Sasha" "Jean" "Jean-Paul" "Miriam" "Walter" "Nacho" "Ignacio"
                "Hector" "Jimmy" "Chuck" "Tuco"]
   :last-opts ["Simons" "Hodges" "Theys" "Kerne" "Abiade" "Martinez" "Havelock"
               "Salamanca" "Rodriguez" "Jones" "Smith" "Brown" "White" "Varga" "McGill"]})
(def item-opts                  ;used chatgpt to generate this data to work with
  [                             ;; shelf / dry goods (fast)
   (->GroceryItem "JiffyMix" 0.99 500)
   (->GroceryItem "Canned Beans" 1.49 400)
   (->GroceryItem "Pasta" 1.29 450)

   ;; cold items (moderate — barcode + bagging care)
   (->GroceryItem "Milk (Gallon)" 3.89 800)
   (->GroceryItem "Eggs (Dozen)" 2.99 900)
   (->GroceryItem "Frozen Pizza" 5.49 850)

   ;; fresh produce (slow — lookup + weighing)
   (->GroceryItem "Bananas" 0.59 1200)
   (->GroceryItem "Apples" 1.99 1300)
   (->GroceryItem "Broccoli" 2.49 1400)

   ;; bulky / awkward (slowest)
   (->GroceryItem "Water Pack (24ct)" 6.99 1600)
   (->GroceryItem "Water Pack (48ct)" 8.99 1800)])

(defn random-name
  "Return a random name to use for a cashier or a customer"
  ([] (random-name false))
  ([make-name-weird?]
   (let [{:keys [:first-opts :last-opts]} name-opts
         first-name (->> (count first-opts) rand-int (nth first-opts))
         last-name (->> (count last-opts) rand-int (nth last-opts))] 
     (if make-name-weird?
       (str last-name " " first-name)
       (str first-name " " last-name)))))

(defn gen-customer
      "Return a collection of `customer-limit` randomly generated customers, where each
   customer will have between 1 and `item-limit` items in cart."
      []
      (let [name (random-name)
            cart (->> (shuffle item-opts)
                       seq
                       (take ((comp inc rand-int) item-limit)))]
        (->Customer name 0 cart)))

(defn create-cashier
  "Spawn a single cashier that will run asynchronously using a go block.
   `checkout-line` is the channel the cashier will pull from to serve the next
   customer."
  [checkout-line]
  ;; fresh cashier that's been thru 0 customers
  (go-loop [worker (->Cashier (random-name true) 0)
            log ""]
    (if-let [customer (<! checkout-line)]
      (let [customers-served (:customers-serviced worker)
            cart (:cart customer)
            total-cost (reduce
                        (fn [price-acc {:keys [:cost :process-time-ms]}]
                          (Thread/sleep process-time-ms)
                          (+ price-acc cost))
                        0.0 
                        cart)
            log-fmt-str "%s just completed their cust. #%d (name=%s), with item_ct=%d and total=%.2f"
            fmt-args [(:name worker) (inc customers-served)
                      (:name customer) (count cart) total-cost]
            log-line (.formatted log-fmt-str (object-array fmt-args))]
        (println log-line)
        (recur (->Cashier (:name worker) (inc customers-served))
               (str log-line "\n" log)))
      ;; once we are done/no more customers to pull from chan, return our log
      (do
        ;; (println log)
        log))))


(defn run-grocery-store
  ;; NOTE: this will be the function (one of the functions?) that we will live demo
  "Function to process the checkout line, etiher with one lonely cashier or with
   multiple cashiers working concurrently."
  [cashier-count]
  ;; channel to concurrently handle customers; reminiscent of go
  (when (>= cashier-count 1)
    (let [checkout-line (chan 50)
          customers (repeatedly customer-limit gen-customer)
          ;; first fire off / setup our cashier(s) to wait for customers
          create-cashier-partial (fn [] (create-cashier checkout-line)) 
          cashiers (vec (repeatedly cashier-count create-cashier-partial))]
      ;; now we feed our customers into the line so that the cashiers can get them out
      ;; we tell everyone to get in line and lock doors outside because store is about to close
      ;; (println customers)
      ;; (println (type customers))
      ;; (println cashiers)
      ;; (println (type cashiers))
      (go
        (doseq [customer customers]
          (>! checkout-line customer))
        (close! checkout-line)) ;like closing a go channel
      ;; here we will retrieve logs from log channel and print them, not
      ;; necessarily waiting on when they come in because we used a buffered
      ;; channel here
      (let [results (reduce (fn [log-acc cashier-chan]
                              (let [result-chan (into [] cashier-chan)
                                    cashier-log (<!! result-chan)]
                                (str cashier-log log-acc)))
                            ""
                            cashiers)]
        results))))

(time (run-grocery-store 1))
(time (run-grocery-store 10))
;; (def res (run-grocery-store 1))
;; (def res (run-grocery-store 10))

(defn usage
      "Print to stdout the usage of the program"
      []
  (let [usage-str "Usage: [program-name] <number-of-cashiers>"]
    (println usage-str)))

(defn -main
      "Will be entrypoint of program once we compile it, so this should be able to
   handle the command line args so that when we make a jar file, the end user can
   choose whether to run the simple version or concurrent version."
      [& args]
      (let [num-cashiers (try
                          (Integer/parseInt (first args))
                          (catch NumberFormatException e
                                 (println
                                  (str "Error: seems you passed an invalid number to use for cashier-count:\n"
                                       (.getMessage e)))
                                 (usage)
                                 (System/exit 1)))]
        (println (str "running grocery store simulation with num-cashiers=" num-cashiers))
        (run-grocery-store num-cashiers)))
