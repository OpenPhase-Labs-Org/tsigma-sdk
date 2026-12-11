package bus

// Message header names carried on every published message. HeaderFailure
// is set only on decode-failure messages.
const (
	// HeaderMethod names the collection method, e.g. "http_pull".
	HeaderMethod = "Tsigma-Method"
	// HeaderDecoder names the decoder that produced the message, e.g. "maxtime".
	HeaderDecoder = "Tsigma-Decoder"
	// HeaderFailure carries the reason a decode-failure message failed.
	HeaderFailure = "Tsigma-Failure"
	// HeaderOpenPhaseVersion carries the OpenPhase protocol version.
	HeaderOpenPhaseVersion = "OpenPhase-Version"
)

// OpenPhaseVersion is the OpenPhase protocol version sent in
// HeaderOpenPhaseVersion. It is the only version any header carries.
const OpenPhaseVersion = "1.1.1"
