// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

//! Copy operations with observable ACK order, including malformed stage frames.

use crate::{OperationData, Result};
use fube_data::{IOperation, OperationMetadata, OperationType};
use std::sync::{Arc, Mutex};

pub(in crate::kernel) type Journal = Arc<Mutex<Vec<String>>>;

struct Operation {
    data: OperationData,
    id: usize,
    journal: Journal,
}

impl IOperation for Operation {
    fn get_metadata(&self) -> Result<OperationMetadata> {
        Ok(OperationMetadata {
            operation_type: OperationType::Normal,
            sequence_number: self.id as i64,
            atomic_group_id: -1,
        })
    }
    fn get_data(&self) -> Result<OperationData> {
        Ok(self.data.clone())
    }
    fn acknowledge(&self) -> Result<()> {
        self.journal
            .lock()
            .unwrap()
            .push(format!("ACK:{}", self.id));
        Ok(())
    }
}

pub(in crate::kernel) fn raw_operation(
    journal: &Journal,
    id: usize,
    segments: Vec<Vec<u8>>,
) -> Arc<dyn IOperation> {
    Arc::new(Operation {
        data: OperationData::new(segments).unwrap(),
        id,
        journal: journal.clone(),
    })
}

pub(in crate::kernel) fn operation(
    journal: &Journal,
    id: usize,
    data: OperationData,
    stage: u32,
) -> Arc<dyn IOperation> {
    let mut segments = data.to_segments();
    segments.push(stage.to_le_bytes().to_vec());
    raw_operation(journal, id, segments)
}
