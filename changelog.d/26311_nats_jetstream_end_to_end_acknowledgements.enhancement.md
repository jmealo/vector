The `nats` source now supports end-to-end acknowledgements in JetStream mode. When a connected sink has `acknowledgements` enabled, a message is acknowledged only after all of its events are delivered, and its ack deadline is extended while they are in flight. A message whose events fail is not acknowledged, so JetStream redelivers it. The consumer must use the `explicit` ack policy; the source does not start otherwise.

authors: jmealo
