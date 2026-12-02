(asdf:defsystem "exchange-demo"
  :description "Rust / SBCL protobuf transport examples"
  :depends-on ("clgrpc" "hunchensocket" "cl-rabbit")
  :serial t
  :components ((:file "package") (:file "protobuf") (:file "common")
               (:file "rabbitmq") (:file "websocket") (:file "grpc")))
