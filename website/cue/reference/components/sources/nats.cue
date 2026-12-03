package metadata

components: sources: nats: {
	title: "NATS"

	features: {
		auto_generated:   true
		acknowledgements: true
		collect: {
			checkpoint: enabled: false
			from: components._nats.features.collect.from
			tls: {
				enabled:                true
				can_verify_certificate: true
				can_verify_hostname:    true
				enabled_default:        false
				enabled_by_scheme:      true
			}
		}
		multiline: enabled: false
		codecs: {
			enabled:         true
			default_framing: "bytes"
		}
	}

	classes: {
		deployment_roles: ["aggregator"]
		delivery:      "best_effort"
		development:   "stable"
		egress_method: "stream"
		stateful:      false
	}

	support: components._nats.support

	installation: {
		platform_name: null
	}

	configuration: generated.components.sources.nats.configuration

	output: {
		logs: record: {
			description: "An individual NATS record."
			fields: {
				message: {
					description: "The raw line from the NATS message."
					required:    true
					type: string: {
						examples: ["53.126.150.246 - - [01/Oct/2020:11:25:58 -0400] \"GET /disintermediate HTTP/2.0\" 401 20308"]
					}
				}
				source_type: {
					description: "The name of the source type."
					required:    true
					type: string: {
						examples: ["nats"]
					}
				}
				subject: {
					description: "The subject from the NATS message."
					required:    true
					type: string: {
						examples: ["nats.subject"]
					}
				}
			}
		}
		metrics: "": {
			description: "Metric events that may be emitted by this source."
		}
		traces: "": {
			description: "Trace events that may be emitted by this source."
		}
	}

	how_it_works: components._nats.how_it_works & {
		jetstream_acknowledgements: {
			title: "End-to-end acknowledgements with JetStream"
			body: """
				When a sink connected to this source has `acknowledgements` enabled, a
				JetStream message is acknowledged only after all of its events are delivered.
				While they are in flight, Vector extends the message's acknowledgement deadline.
				A message whose events fail is not acknowledged, and JetStream delivers it again
				after the consumer's `ack_wait` (or `backoff`), up to its `max_deliver`.

				The consumer must use the `explicit` acknowledgement policy. The source does not
				start otherwise.

				Vector can only extend the deadline of messages it has taken from the NATS client.
				Messages that the client has already pulled, but that Vector has not yet read
				because a sink is slow or down, are delivered again once their deadline passes.
				This causes duplicate events, not loss. To limit it, set
				`jetstream.batch_config.batch` to a small value and set the consumer's `ack_wait`
				longer than the sink stalls you expect.

				Core NATS subscriptions have no acknowledgements and remain best effort.
				"""
		}
	}
}
