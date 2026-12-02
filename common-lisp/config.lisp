(in-package :exchange-demo)

;; Keep your existing real URL/password here; no credentials included in the archive.
(defparameter *amqp-url*
  "amqps://exchange_demo:YOUR_PASSWORD@romach.space:5671/exchange_demo")
(defparameter *rabbit-workers* 2)
(defparameter *rabbit-timeout* 600)
(defparameter *rabbit-request-queue* "demo.lisp.inbox")
(defparameter *rabbit-rust-queue* "demo.rust.inbox")
(defparameter *max-file* (* 500 1024 1024))

;; NATS connection settings (local configuration; do not commit real passwords).
(defparameter *nats-url* "tls://romach.space:4222")
(defparameter *nats-user* "exchange_demo")
(defparameter *nats-password* "YOUR_NATS_PASSWORD")
(defparameter *nats-ca-file*
  "/etc/ssl/certs/ca-certificates.crt")
(defparameter *nats-lisp* "demo.nats.lisp")
(defparameter *nats-rust* "demo.nats.rust")
(defparameter *nats-chunk* (* 4 1024 1024))
(defparameter *nats-max-wire* (* 500 1024 1024))
(defparameter *nats-timeout-ms* 600000)



(defparameter *js-lisp* "demo.js.lisp")
(defparameter *js-rust* "demo.js.rust")
(defparameter *js-lisp-consumer* "lisp_worker")
(defparameter *js-chunk* (* 4 1024 1024))
(defparameter *js-max-wire* (* 500 1024 1024))
(defparameter *js-pull-ms* 5000)
(defparameter *js-test-timeout* 1800)
(defparameter *js-test-file* "/home/rmch/clserv/protobuf_exchange/fixtures/lisp.bin")
(defparameter *js-spool-directory* "received/jetstream-spool/")
