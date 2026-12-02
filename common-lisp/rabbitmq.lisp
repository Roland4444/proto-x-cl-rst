(in-package :exchange-demo)

(defun rabbit-url ()
  (unless (and (>= (length *amqp-url*) 8)
               (string= "amqps://" *amqp-url* :end2 8))
    (error "AMQPS required"))
  *amqp-url*)

(defmacro with-rabbit (() &body body)
  `(let ((url (rabbit-url)))
     (cl-bunny:with-connection (url)
       (cl-bunny:with-channel () ,@body))))

(defun rabbit-declare-queues ()
  (let ((inbox (cl-bunny:queue.declare :name *rabbit-request-queue*
                                       :durable t :exclusive nil :auto-delete nil)))
    (cl-bunny:queue.declare :name *rabbit-rust-queue*
                            :durable t :exclusive nil :auto-delete nil)
    inbox))

(defun rabbit-publish (p request-p)
  (assert (eq (not (null request-p)) (zerop (length (packet-status p)))))
  (let ((props (list :content-type "application/protobuf"
                     :delivery-mode 2 :correlation-id (packet-id p))))
    ;; Request = reply-to set to the sender's fixed inbox. Response = absent.
    (when request-p
      (setf props (append props (list :reply-to *rabbit-request-queue*))))
    (format t "~&[RABBIT] PUBLISH ~A ~A ~D bytes~%"
            (if request-p "REQUEST" "RESPONSE") (packet-id p) (length (packet-data p)))
    (finish-output)
    (multiple-value-bind (message acked)
        (cl-bunny:publish (cl-bunny:exchange.default) (encode-packet p)
                          :routing-key *rabbit-rust-queue*
                          :mandatory t :nowait nil :properties props)
      (declare (ignore message))
      (unless acked (error "RabbitMQ publish not confirmed: ~A" (packet-id p))))
    (format t "~&[RABBIT] CONFIRMED ~A~%" (packet-id p))
    (finish-output)))

(defun rabbit-save-response (id bytes matched-p)
  (assert (safe-name-p id))
  (let* ((dir (if matched-p "rabbitmq-responses" "rabbitmq-unmatched"))
         (name (format nil "received/~A/~A-~D-~D-~D.protobuf"
                       dir id (get-universal-time) (get-internal-real-time) (random 1000000000)))
         (path (merge-pathnames name *root*)))
    (ensure-directories-exist path)
    (with-open-file (out path :direction :output :element-type '(unsigned-byte 8)
                              :if-exists :error :if-does-not-exist :create)
      (write-sequence bytes out))
    (unless matched-p
      (format t "~&[RABBIT] UNMATCHED RESPONSE ~A -> ~A~%" id path)
      (finish-output))))

(defun rabbit-handle-message (message &optional pending)
  ;; PENDING is the reverse/duplex session's hash table (only its dispatcher uses it).
  ;; Returns :REQUEST / :RESPONSE / :INVALID for the test counters.
  (let* ((bytes (cl-bunny:message-body message))
         (id (cl-bunny:message-correlation-id message))
         (reply-to (cl-bunny:message-reply-to message))
         (request-p (and (stringp reply-to) (plusp (length reply-to))))
         (p (handler-case (decode-packet bytes) (error () nil))))
    (unless (and p (safe-name-p id) (equal id (packet-id p))
                 (eq (not (null request-p)) (zerop (length (packet-status p))))
                 (or (not request-p) (equal reply-to *rabbit-rust-queue*)))
      (format *error-output* "~&[RABBIT] Invalid packet/envelope; rejected~%")
      (cl-bunny:message.nack message :requeue nil)
      (return-from rabbit-handle-message :invalid))
    (format t "~&[RABBIT] RECEIVED ~A ~A ~D bytes~%"
            (if request-p "REQUEST" "RESPONSE") id (length bytes))
    (finish-output)
    (if request-p
        (let ((response
                (handler-case (process-packet p "rabbitmq")
                  (error (e)
                    (format *error-output* "~&[RABBIT] Processing error: ~A~%" e)
                    (make-instance 'packet :id id :status "ERROR" :text "Processing failed")))))
          ;; Operational failure propagates: closing the connection requeues unacked delivery.
          (rabbit-publish response nil)
          (cl-bunny:message.ack message)
          :request)
        (let ((req (and pending (gethash id pending))))
          ;; Keep the original protobuf even if this session did not issue the request.
          (rabbit-save-response id bytes (not (null req)))
          (cl-bunny:message.ack message)
          (when req
            (verify-reverse req p "rabbit-reverse")
            (remhash id pending))
          :response))))

(defun rabbit-worker ()
  (handler-case
      (with-rabbit ()
        (let ((q (rabbit-declare-queues)))
          (cl-bunny:channel.confirm)
          (cl-bunny:qos :prefetch-count 1)
          (cl-bunny:subscribe q #'rabbit-handle-message :type :sync :no-ack nil)
          (format t "~&[RABBIT] READY ~A~%" *rabbit-request-queue*)
          (finish-output)
          (cl-bunny:consume :one-shot nil :timeout 1)))
    (error (e)
      (format *error-output* "~&[RABBIT] Worker stopped: ~A~%" e)
      (finish-output *error-output*))))

(defun start-rabbit ()
  (loop for i from 1 to *rabbit-workers*
        collect (sb-thread:make-thread #'rabbit-worker :name (format nil "rabbit-worker-~D" i))))

(defun rabbit-reverse (&key (expected-incoming 0))
  ;; Run this mode INSTEAD of rabbit. It is the only Lisp inbox reader in this test.
  ;; It handles incoming requests while waiting for its own replies.
  (with-rabbit ()
    (let ((q (rabbit-declare-queues))
          (pending (make-hash-table :test 'equal))
          (incoming 0)
          (requests (make-reverse-requests)))
      (cl-bunny:channel.confirm)
      (cl-bunny:qos :prefetch-count 1)
      (dolist (p requests)
        (setf (gethash (packet-id p) pending) p))
      (cl-bunny:subscribe
       q (lambda (m)
           (when (eq :request (rabbit-handle-message m pending)) (incf incoming)))
       :type :sync :no-ack nil :exclusive t)
      (format t "~&[RABBIT] REVERSE READY ~A~%" *rabbit-request-queue*)
      (finish-output)
      (dolist (p requests) (rabbit-publish p t))
      (let ((deadline (+ (get-internal-real-time)
                         (* *rabbit-timeout* internal-time-units-per-second))))
        (loop while (or (plusp (hash-table-count pending)) (< incoming expected-incoming))
              do (when (>= (get-internal-real-time) deadline)
                   (error "RabbitMQ reply timeout: ~D pending, ~D/~D incoming"
                          (hash-table-count pending) incoming expected-incoming))
                 (cl-bunny:consume :one-shot t :timeout 1)))
      (format t "~&[RABBIT] REVERSE DONE~%")
      (finish-output))))
