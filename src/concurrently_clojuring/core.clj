;; taken from "Clojure for the Brave and True" p. 235
(ns concurrently-clojuring.core
  (:gen-class)
  (:require
   [clojure.core.async
    :as a
    :refer [<! <!! >! chan close! go go-loop]]))

(import java.lang.Thread)

;;; CUSTOM TYPES: defined via records, these are ways to bundle data together like a struct
(defrecord GroceryItem [item-name cost process-time-ms])
(defrecord Customer [name bill cart])
(defrecord Cashier [name customers-serviced])

;;; GLOBALS: these are constants that change settings for the program
(def customer-limit 6)
(def item-limit 3)
(def name-opts
  {:first-opts ["John" "Sally" "Sue" "Levell" "Don" "Mark" "Micheal" "Miguel" "Lalo"
                "Leo" "Randle" "Giovanni" "Giuseppe" "Edoardo" "Vittorio" "Angel" "Dio"
                "Eren" "Sasha" "Jean" "Jean-Paul" "Miriam" "Walter" "Nacho" "Ignacio"
                "Hector" "Jimmy" "Chuck" "Tuco"]
   :last-opts ["Simons" "Hodges" "Theys" "Kerne" "Martinez" "Havelock"
               "Salamanca" "Rodriguez" "Jones" "Smith" "Brown" "White" "Varga"
               "McGill" "Addams"]
   :weird-opts ["Pontificus" "Mandalore" "Mand'alor" "Handsome Jack"
                "Pack-a-Punch" "'This is not a name'" "Refrigerant"
                "Blazkowicz" "Tyrannus" "Imperator" "Augustus" "Count"
                "Anakin" "Skywalker" "Palpatine" "Corvo" "'The Boatman'"]})
(def item-opts                  ;used chatgpt to generate this data to work with
  [                             ;; shelf / dry goods (fast)
   (->GroceryItem "JiffyMix" 0.99 500)
   (->GroceryItem "Canned Beans" 1.49 400)
   (->GroceryItem "Pasta" 1.29 450)

   ;; cold items (moderate: barcode + bagging care)
   (->GroceryItem "Milk (Gallon)" 3.89 800)
   (->GroceryItem "Eggs (Dozen)" 2.99 900)
   (->GroceryItem "Frozen Pizza" 5.49 850)

   ;; fresh produce (slow: lookup + weighing)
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
   (let [{:keys [:first-opts :last-opts :weird-opts]} name-opts
         name-picker (fn [name-opts] (->> (count name-opts) rand-int (nth name-opts)))
         first-name (name-picker first-opts)
         last-name (name-picker last-opts)
         weird-name (name-picker weird-opts)]
     (if make-name-weird?
       (str weird-name " " last-name)
       (str first-name " " last-name)))))

(defn gen-customer
  "Return a collection of randomly generated customers, where each
   customer will have between 1 and `item-limit` items in cart."
  ([] (gen-customer item-limit))
  ([max-items]
   (let [name (random-name)
         cart (->> (shuffle item-opts)
                   seq
                   (take ((comp inc rand-int) max-items)))]
     (->Customer name 0 cart))))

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
            ;; for printing info to the screen
            log-fmt-str (str "%s just completed their customer "
                             "#%d (name=%s), with item_ct=%d and total=$%.2f")
            fmt-args [(:name worker) (inc customers-served)
                      (:name customer) (count cart) total-cost]
            log-line (.formatted log-fmt-str (object-array fmt-args))]
        (println log-line)
        (recur (->Cashier (:name worker) (inc customers-served))
               (str log-line "\n" log)))
      ;; what happen when pulling customer from line gives nil?
      log)))


(defn run-grocery-store
  "Function to process the checkout line, etiher with one lonely cashier or with
   multiple cashiers working concurrently. Version with 1 arg is meant to be used
  interactively and it will inherit the global constants. Version that takes 3 args is
  for main to call so it can override some configuration easily"
  ([cashier-count] (run-grocery-store cashier-count item-limit customer-limit))
  ([cashier-count item-limit customer-limit]
   ;; channel to concurrently handle customers; reminiscent of go
   (if (>= cashier-count 1)
     (let [checkout-line (chan 50)
           gen-customer-fn (fn [] (gen-customer item-limit))
           customers (repeatedly customer-limit gen-customer-fn)
           ;; first fire off / setup our cashier(s) to wait for customers
           create-cashier-fn (fn [] (create-cashier checkout-line))
           cashiers (vec (repeatedly cashier-count create-cashier-fn))]
       ;; now we feed our customers into the line so that the cashiers can get
       ;; them out we tell everyone to get in line and lock doors outside
       ;; because store is about to close
       (go
         (doseq [customer customers]
           (>! checkout-line customer))
         (close! checkout-line))        ;like closing a go channel
       ;; here we will retrieve logs from log channel and print them, not
       ;; necessarily waiting on when they come in because we used a buffered
       ;; channel here
       (let [cashier-logs (reduce (fn [log-acc cashier-chan]
                                    (let [result-chan (a/into [] cashier-chan)
                                          [cashier-log] (<!! result-chan)]
                                      (str cashier-log log-acc)))
                                  ""
                                  cashiers)]
         cashier-logs))
     (printf "invalid number of cashiers passed! num-cashiers=%d" cashier-count))))

;; uncomment for demo
;; (time (run-grocery-store 1))
;; (time (run-grocery-store 3))

(defn usage
  "Print to stdout the usage of the program"
  []
  (println "Usage: [program-name] <number-of-cashiers>"))

(defn -main
  "Will be entrypoint of program once we compile it, so this should be able to
   handle the command line args so that when we make a jar file, the end user can
   choose whether to run the simple version or concurrent version."
  [& args]
  (let [num-cashiers (try
                       (Integer/parseInt (first args))
                       (catch NumberFormatException e
                         (println
                          "Error: seems you passed an invalid number "
                          "to use for cashier-count. Java tells us:\n\t"
                          (.getMessage e))
                         (usage)
                         (System/exit 1)))
        my-item-limit 5
        my-max-customers 20]
    (println "CS 341 Homework 6: CONCURRENTLY CLOJURING")
    (println "By: Levell Kensey and Daunovan McCullough")
    (println "-> running noninteractively, automatically setting max-customers=20\n"
             "  and max-items-in-cart=5")
    (println "-> running grocery store simulation with num-cashiers=" num-cashiers)
    (time
     (do
       (run-grocery-store num-cashiers my-item-limit my-max-customers)
       (println)))
    (println "Now try running with more/less cashiers and see how that\n"
             "affects total time!")))
