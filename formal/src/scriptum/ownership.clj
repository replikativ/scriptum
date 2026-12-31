(ns ^:ansatz/lean scriptum.ownership
  "Projection of one root and of a transfer between two roots."
  (:require [ansatz.core :as a]))

(a/load-init!)

;; Natural numbers stand for distinct durable identifiers.
(a/defn matches [attempt :- Nat, receipt :- Nat] Bool
  (Nat.beq attempt receipt))

(a/defn survive [held :- Bool, release :- Bool] Bool
  (if release false held))

(a/defn recover [present :- Bool, sealed :- Bool] Bool
  (Bool.and present sealed))

(a/defn protected [old :- Bool, replacement :- Bool] Bool
  (Bool.or old replacement))

;; Names are single-use under an authority. The host establishes session
;; death and approval before a name-based cleanup. Native release by
;; receipt additionally checks an independently supplied attempt.
(a/defn entitled [tagged :- Bool, authority :- Nat, caller :- Nat] Bool
  (Bool.and tagged (Nat.beq authority caller)))

(a/theorem requires-authority [t :- Bool, a :- Nat, c :- Nat]
  (=> (= (entitled t a c) true) (And (= t true) (= a c)))
  (intro h)
  (simp only [entitled Bool.and_eq_true] at h)
  (exact (And.intro (And.left h) (Nat.eq_of_beq_eq_true (And.right h)))))

(a/theorem receipt-matches [u :- Nat, v :- Nat]
  (=> (= (matches u v) true) (= u v))
  (intro h)
  (exact (Nat.eq_of_beq_eq_true h)))

(a/theorem denied-preserves [t :- Bool, a :- Nat, c :- Nat, h :- Bool]
  (=> (= (entitled t a c) false) (= (survive h (entitled t a c)) h))
  (intro denied)
  (simp [survive denied]))

(a/theorem restart-held []
  (= (recover true true) true)
  (exact rfl))

(a/theorem restart-interrupted []
  (= (recover true false) false)
  (exact rfl))

;; Project one version shared by a retiring session and its successor.
;; A pending replacement does not count as protection. Each sweep reads
;; the complete inventory under the same exclusion as the transition.
(a/inductive Transfer [] :in Prop
  :indices [old Bool replacement Bool present Bool]
  (start :where [true false true])
  (acquire [p Bool] [r (Transfer true false p)] :where [true true p])
  (retire [p Bool] [r (Transfer true true p)] :where [false true p])
  (restart [o Bool] [n Bool] [p Bool] [r (Transfer o n p)]
           :where [(recover o true) (recover n true) p])
  (sweep [o Bool] [n Bool] [p Bool] [r (Transfer o n p)]
         :where [o n (Bool.and (protected o n) p)]))

(a/theorem handoff [o :- Bool, n :- Bool, p :- Bool]
  (=> (Transfer o n p) (And (= (protected o n) true) (= p true)))
  (intro trace)
  (induction trace)
  (case [start] (exact (And.intro rfl rfl)))
  (case [acquire p r ih] (exact (And.intro rfl (And.right ih))))
  (case [retire p r ih] (exact (And.intro rfl (And.right ih))))
  (case [restart o n p r ih]
    (simp [recover])
    (exact ih))
  (case [sweep o n p r ih]
    (rw [(And.left ih) (And.right ih)])
    (exact (And.intro rfl rfl))))
