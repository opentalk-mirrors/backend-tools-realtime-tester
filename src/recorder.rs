use std::collections::BTreeSet;

use opentalk_client::types::common::streaming::StreamingTargetId;

#[derive(Debug, Default)]
pub(crate) struct Recorder {
    pub(crate) target_ids: BTreeSet<StreamingTargetId>,
    pub(crate) started: bool,
}

impl Recorder {
    pub fn new(target_ids: BTreeSet<StreamingTargetId>) -> Self {
        Self {
            target_ids,
            started: false,
        }
    }
}
