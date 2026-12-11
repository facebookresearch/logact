/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

// Cargo crate root for generated protobuf code.

pub mod agent_bus {
    tonic::include_proto!("agent_bus");
}

pub mod appserver {
    tonic::include_proto!("appserver");
}

pub mod writer_fence {
    tonic::include_proto!("writer_fence");
}
