/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Conditional write space implementations.

mod fenced_write_once_space;
mod flagged_write_once_space;
mod in_memory_conditional_write_space;
mod write_once_space_adapter;

pub use fenced_write_once_space::FencedWriteOnceSpace;
pub use fenced_write_once_space::MAX_ATTEMPTS;
pub use fenced_write_once_space::ViewFactory;
pub use flagged_write_once_space::FlaggedWriteOnceSpace;
pub use in_memory_conditional_write_space::InMemoryConditionalWriteSpace;
pub use write_once_space_adapter::WriteOnceSpaceAdapter;
pub use writer_fence_proto_rust::writer_fence as storage_proto;
