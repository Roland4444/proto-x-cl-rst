(in-package :exchange-demo)
(asdf:load-system :cl-json)

;; Use the existing libnats only. No custom shared library.
(defvar *js-connection* nil)
;; Existing nats.lisp supplies TLS/authentication and byte-vector helpers.
(cffi:defcfun ("natsConnection_JetStream" %js-context) :int
  (out :pointer) (nc :pointer) (opts :pointer))
(cffi:defcfun ("jsCtx_Destroy" %js-destroy) :void (js :pointer))
(cffi:defcfun ("js_PullSubscribe" %js-subscribe) :int
  (out :pointer) (js :pointer) (subject :string) (durable :string) (opts :pointer) (subopts :pointer) (err :pointer))
(cffi:defcstruct js-msg-list (msgs :pointer) (count :int))
(cffi:defcfun ("natsSubscription_Fetch" %js-fetch) :int
  (list :pointer) (sub :pointer) (batch :int) (timeout :int64) (err :pointer))
(cffi:defcfun ("natsMsgList_Destroy" %js-list-destroy) :void (list :pointer))

(defun js-open (fn)
  (nats-open
   (lambda (nc)
     (cffi:with-foreign-objects ((ctx :pointer) (sub :pointer))
       (setf (cffi:mem-ref ctx :pointer) (cffi:null-pointer)
             (cffi:mem-ref sub :pointer) (cffi:null-pointer))
       (unwind-protect
            (progn
              (nats-check (%js-context ctx nc (cffi:null-pointer)) "JetStream context")
              (nats-check (%js-subscribe sub (cffi:mem-ref ctx :pointer)
                                         (concatenate 'string *js-lisp* ".>") *js-lisp-consumer*
                                         (cffi:null-pointer) (cffi:null-pointer) (cffi:null-pointer))
                          "JetStream pull subscribe (run Rust jetstream_init first)")
              (let ((*js-connection* nc))
                (funcall fn (cffi:mem-ref ctx :pointer) (cffi:mem-ref sub :pointer))))
         (unless (cffi:null-pointer-p (cffi:mem-ref sub :pointer)) (%nats-sub-destroy (cffi:mem-ref sub :pointer)))
         (unless (cffi:null-pointer-p (cffi:mem-ref ctx :pointer)) (%js-destroy (cffi:mem-ref ctx :pointer))))))))

(defun js-transfer-id ()
  (let ((bytes (make-array 16 :element-type '(unsigned-byte 8))))
    (with-open-file (in "/dev/urandom" :element-type '(unsigned-byte 8))
      (assert (= 16 (read-sequence bytes in))))
    (format nil "~{~2,'0X~}" (coerce bytes 'list))))

(defun js-request (subject bytes)
  (cffi:with-foreign-object (out :pointer)
    (setf (cffi:mem-ref out :pointer) (cffi:null-pointer))
    (unwind-protect
         (progn
           (nats-with-data bytes
             (lambda (ptr len)
               (nats-check (%nats-request out *js-connection* subject ptr len
                                          *nats-timeout-ms*) subject)))
           (nats-message-bytes (cffi:mem-ref out :pointer)))
      (unless (cffi:null-pointer-p (cffi:mem-ref out :pointer))
        (%msg-destroy (cffi:mem-ref out :pointer))))))

(defun js-json-field (object name)
  (cdr (find name object :key (lambda (entry) (string (car entry)))
             :test #'string-equal)))

(defun js-publish-packet (js p)
  (declare (ignore js))
  (let* ((wire (encode-packet p)) (size (length wire))
         (id (packet-id p)) (total (ceiling size *js-chunk*)))
    (assert (and (nats-id-p id) (<= 1 size *js-max-wire*)))
    (loop for i below total for offset = (* i *js-chunk*)
          for end = (min size (+ offset *js-chunk*))
          for subject = (format nil "~A.~A.~D.~D" *js-rust* id i total)
          do (format t "~&[JS] PUBLISH ~A ~D/~D (~D bytes)~%" id (1+ i) total (- end offset))
             (finish-output)
             (let* ((raw (js-request subject (subseq wire offset end)))
                    (json (sb-ext:octets-to-string raw :external-format :utf-8))
                    (ack (cl-json:decode-json-from-string json)))
               (unless (and (null (js-json-field ack "ERROR"))
                            (equal (js-json-field ack "STREAM") "RUST_INBOX")
                            (integerp (js-json-field ack "SEQ")))
                 (error "JetStream publish rejected: ~A" json)))
             (format t "~&[JS] STORED ~A ~D/~D~%" id (1+ i) total)
             (finish-output))))

(defun js-ack-confirmed (msg)
  (let ((reply (%msg-reply msg)))
    (assert (not (cffi:null-pointer-p reply)) () "Missing ACK subject")
    (let ((subject (cffi:foreign-string-to-lisp reply)))
      (assert (and (>= (length subject) 8) (string= "$JS.ACK." subject :end2 8)))
      ;; JetStream double ACK protocol; wait using configured request timeout.
      (js-request subject (sb-ext:string-to-octets "+ACK" :external-format :utf-8))
      (format t "~&[JS] ACK CONFIRMED~%") (finish-output))))

(defun js-part-path (dir i)
  (merge-pathnames (format nil "~D.part" i) dir))

(defun js-stage (subject data)
  (destructuring-bind (demo proto side id index count) (uiop:split-string subject :separator '(#\.))
    (assert (and (string= demo "demo") (string= proto "js") (string= side "lisp") (nats-id-p id)))
    (let* ((i (parse-integer index)) (total (parse-integer count))
           (dir (merge-pathnames (format nil "~A~A/~D/" *js-spool-directory* id total) *root*))
           (path (js-part-path dir i)))
      (assert (and (<= 1 total (ceiling *js-max-wire* *js-chunk*)) (<= 0 i (1- total))
                   (<= 1 (length data) *js-chunk*) (or (= i (1- total)) (= (length data) *js-chunk*))))
      (ensure-directories-exist path)
      (if (probe-file path)
          (assert (equalp data (read-octets path)) () "conflicting duplicate chunk")
          (let ((tmp (merge-pathnames (format nil "~D.tmp" i) dir)))
            (with-open-file (out tmp :direction :output :element-type '(unsigned-byte 8)
                                 :if-exists :supersede :if-does-not-exist :create)
              (write-sequence data out) (finish-output out))
            (rename-file tmp path)))
      (format t "~&[JS] RECEIVED ~A ~D/~D~%" id (1+ i) total) (finish-output)
      (when (loop for n below total always (probe-file (js-part-path dir n)))
        (let* ((parts (loop for n below total collect (read-octets (js-part-path dir n))))
               (size (reduce #'+ parts :key #'length)))
          (assert (<= size *js-max-wire*))
          (decode-packet (nats-join parts size)))))))

(defun js-fetch-one (sub fn)
  (cffi:with-foreign-object (msgs '(:struct js-msg-list))
    (setf (cffi:foreign-slot-value msgs '(:struct js-msg-list) 'msgs) (cffi:null-pointer)
          (cffi:foreign-slot-value msgs '(:struct js-msg-list) 'count) 0)
    (unwind-protect
         (let ((status (%js-fetch msgs sub 1 *js-pull-ms* (cffi:null-pointer))))
           (cond ((zerop status)
                  (when (plusp (cffi:foreign-slot-value msgs '(:struct js-msg-list) 'count))
                    (let ((msg (cffi:mem-aref (cffi:foreign-slot-value msgs '(:struct js-msg-list) 'msgs) :pointer 0)))
                      (funcall fn (js-stage (%msg-subject msg) (nats-message-bytes msg)))
                      ;; Only reached after saving chunk or processing completed packet.
                      (js-ack-confirmed msg))))
                 ((or (search "timeout" (string-downcase (%nats-error status)))
                      (search "timed out" (string-downcase (%nats-error status)))) nil)
                 (t (nats-check status "JetStream fetch"))))
      (%js-list-destroy msgs))))

(defun js-serve ()
  (js-open (lambda (js sub)
             (format t "~&[JS] READY ~A~%" *js-lisp-consumer*) (finish-output)
             (loop
               (handler-case
                   (js-fetch-one sub
                     (lambda (p)
                       (when p
                         (assert (string= (packet-status p) "") () "Unexpected response; do not mix test modes")
                         (js-publish-packet js (process-packet p "jetstream")))))
                 (error (e)
                   (format *error-output* "~&[JS] RETRY / ACK NOT CONFIRMED: ~A~%" e)
                   (finish-output *error-output*)
                   (sleep 2)))))))

(defun js-reverse ()
  (let* ((id (js-transfer-id))
         (reqs (list (make-instance 'packet :id (concatenate 'string id "-text") :text "Привет из Lisp JetStream!")
                     (make-instance 'packet :id (concatenate 'string id "-file") :text "file"
                                    :filename (file-namestring *js-test-file*) :data (read-octets *js-test-file*))))
         (done (make-hash-table :test 'equal)) (start (get-universal-time)))
    (js-open (lambda (js sub)
               (dolist (p reqs) (js-publish-packet js p))
               (format t "~&[JS] ALL REQUESTS STORED~%") (finish-output)
               (loop while (< (hash-table-count done) (length reqs))
                     do (assert (< (- (get-universal-time) start) *js-test-timeout*) () "JetStream test timeout")
                        (js-fetch-one sub
                          (lambda (p)
                            (when p
                              (assert (plusp (length (packet-status p))) () "Unexpected request; do not mix test modes")
                              (let ((req (find (packet-id p) reqs :key #'packet-id :test #'string=)))
                                (if req (progn (verify-reverse req p "jetstream-reverse")
                                               (setf (gethash (packet-id p) done) t))
                                    (format t "~&[JS] unmatched reply ~A; retained in spool~%" (packet-id p))))))))))
    (format t "~&[JS] REVERSE DONE~%")))

(defun js-self-test ()
  (self-test)
  (let* ((p (make-instance 'packet :id "self-test" :text "JetStream"))
         (wire (encode-packet p)) (id (js-transfer-id))
         (result (js-stage (format nil "~A.~A.0.1" *js-lisp* id) wire)))
    (assert (string= (packet-id result) (packet-id p)))
    (assert (string= (packet-text result) (packet-text p))))
  (format t "~&JETSTREAM SPOOL OK~%"))
