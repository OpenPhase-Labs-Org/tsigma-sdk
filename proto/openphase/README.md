# OpenPhase protocol protos (vendored)

A verbatim copy of the `openphase/` tree of the OpenPhase protocol
(`OpenPhase-Labs-Org/openphase-protocol`), protocol version 1.1.1. The protocol
repository is the authority; these files are never edited here. To update them,
copy the tree again from a tagged protocol release, then run `buf generate`.

The SDK holds the one Go copy of these types (`gen/openphase/v1`). Go programs that
publish or read OpenPhase batches import it rather than generating their own, because
Go refuses to load two generated copies of the same protobuf types.
