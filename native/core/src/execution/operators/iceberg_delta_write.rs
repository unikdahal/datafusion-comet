// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Native writer for Iceberg position-delta writes (Spark's `WriteDelta`), the task side of
//! merge-on-read row-level commands on format version 2 tables.
//!
//! It is the counterpart of the writers iceberg-java's `SparkPositionDeltaWrite` runs, and so far
//! covers `DeleteOnlyDeltaWriter`: every input row deletes one row of one data file. The task's
//! position delete files go back to the JVM as one V2 delete manifest per partition spec, along
//! with the data files they reference, and the JVM commits them through Iceberg.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StructArray};
use arrow::datatypes::{
    DataType, Field, Fields, Int32Type, Int64Type, Schema as ArrowSchema, SchemaRef,
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use iceberg::arrow::delete_file_loader::load_file_scoped_position_deletes;
use iceberg::arrow::{arrow_struct_to_literal, schema_to_arrow_schema, type_to_arrow_type};
use iceberg::delete_vector::DeleteVector;
use iceberg::io::FileIO;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, Literal, ManifestContentType, PartitionKey,
    PartitionSpec, PartitionSpecRef, SchemaRef as IcebergSchemaRef, Struct as IcebergStruct,
    StructType, Type,
};
use iceberg::writer::base_writer::position_delete_writer::position_delete_schema;
use iceberg::writer::base_writer::sorting_position_only_delete_writer::{
    SortingPositionOnlyDeleteWriter, SortingPositionOnlyDeleteWriterBuilder,
};
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::file::properties::WriterProperties;
use prost::Message;

use datafusion_comet_proto::spark_operator::{
    IcebergDeleteGranularity, IcebergDeleteManifest, IcebergDeltaTaskPayload, IcebergDeltaWrite,
    IcebergRewritableDeleteFile, IcebergWriteCommon,
};

use crate::cloud::s3::credential_bridge::AccessMode;
use crate::execution::operators::iceberg_common::load_file_io;
use crate::execution::operators::iceberg_partition_path::CometLocationGenerator;
use crate::execution::operators::iceberg_write::{
    build_output_batch, build_writer_properties, encode_files_as_manifest, file_name_prefix,
    iceberg_err, output_with_cleanup_ack, parse_iceberg_schema, parse_partition_spec, AbortOnDrop,
    TrackingLocationGenerator,
};

/// Input columns, in the order `IcebergDeltaWrite` documents.
const OPERATION: usize = 0;
const FILE_PATH: usize = 1;
const POSITION: usize = 2;
const SPEC_ID: usize = 3;
const PARTITION: usize = 4;
const NUM_INPUT_COLUMNS: usize = 5;

/// Spark's `RowDeltaUtils.DELETE_OPERATION`.
const DELETE_OPERATION: i32 = 1;

/// Native Iceberg position-delta write operator. Emits one row per task: an encoded
/// `IcebergDeltaTaskPayload` and the locations of the files the task wrote.
pub struct IcebergDeltaWriteExec {
    input: Arc<dyn ExecutionPlan>,
    task: Arc<DeltaWriteTask>,
    plan_properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

/// Everything a write task needs besides its input.
struct DeltaWriteTask {
    common: IcebergWriteCommon,
    iceberg_schema: IcebergSchemaRef,
    specs: HashMap<i32, DeltaPartitionSpec>,
    file_granularity: bool,
    /// By data file path.
    rewritable_deletes: HashMap<String, Vec<IcebergRewritableDeleteFile>>,
    writer_properties: WriterProperties,
    target_file_size: usize,
    partition_id: Option<i32>,
    task_attempt_id: Option<i64>,
}

impl IcebergDeltaWriteExec {
    pub fn try_new(input: Arc<dyn ExecutionPlan>, proto: IcebergDeltaWrite) -> DFResult<Self> {
        let common = proto.common.ok_or_else(|| {
            DataFusionError::Internal("IcebergDeltaWrite missing common payload".into())
        })?;
        let settings = proto.delete_parquet_settings.as_ref().ok_or_else(|| {
            DataFusionError::Internal("IcebergDeltaWrite missing delete_parquet_settings".into())
        })?;
        let writer_properties = build_writer_properties(settings)?;
        let granularity =
            IcebergDeleteGranularity::try_from(proto.delete_granularity).map_err(|_| {
                DataFusionError::Internal(format!(
                    "Unknown IcebergDeleteGranularity proto value: {}",
                    proto.delete_granularity
                ))
            })?;
        let num_columns = input.schema().fields().len();
        if num_columns != NUM_INPUT_COLUMNS {
            return Err(DataFusionError::Internal(format!(
                "IcebergDeltaWrite expects {NUM_INPUT_COLUMNS} input columns, got {num_columns}"
            )));
        }
        let iceberg_schema = parse_iceberg_schema(&common.iceberg_schema_json)?;
        let mut specs = HashMap::with_capacity(proto.partition_specs.len());
        for spec in proto.partition_specs {
            let spec = DeltaPartitionSpec::try_new(
                &spec.partition_spec_json,
                spec.partition_ordinals,
                &iceberg_schema,
            )?;
            specs.insert(spec.spec.spec_id(), spec);
        }
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(build_output_schema()),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            task: Arc::new(DeltaWriteTask {
                common,
                iceberg_schema,
                specs,
                file_granularity: granularity == IcebergDeleteGranularity::File,
                rewritable_deletes: proto
                    .rewritable_deletes
                    .into_iter()
                    .map(|deletes| (deletes.data_file_path, deletes.delete_files))
                    .collect(),
                writer_properties,
                target_file_size: proto.target_delete_file_size_bytes as usize,
                partition_id: proto.partition_id,
                task_attempt_id: proto.task_attempt_id,
            }),
            plan_properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl ExecutionPlan for IcebergDeltaWriteExec {
    fn name(&self) -> &str {
        "IcebergDeltaWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "IcebergDeltaWriteExec requires exactly one child".into(),
            ));
        }
        Ok(Arc::new(Self {
            input: children.pop().unwrap(),
            task: Arc::clone(&self.task),
            plan_properties: Arc::clone(&self.plan_properties),
            metrics: self.metrics.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let write_time = MetricBuilder::new(&self.metrics).subset_time("write_time", partition);
        let reservation = MemoryConsumer::new(format!("IcebergDeltaWriteExec[{partition}]"))
            .register(context.memory_pool());
        let input = self.input.execute(partition, context)?;
        let task = Arc::clone(&self.task);
        let output_schema = self.schema();
        let output = {
            let output_schema = Arc::clone(&output_schema);
            async move {
                let (payload, mut abort_guard) = task.run(input, write_time, reservation).await?;
                let batch = build_output_batch(
                    payload.encode_to_vec(),
                    &abort_guard.locations(),
                    &output_schema,
                );
                match batch {
                    Ok(batch) => {
                        Ok::<_, DataFusionError>(output_with_cleanup_ack(batch, abort_guard))
                    }
                    Err(e) => {
                        abort_guard.abort().await;
                        Err(e)
                    }
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            futures::stream::once(output).try_flatten(),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl fmt::Debug for IcebergDeltaWriteExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the whole proto: the catalog properties can hold credentials.
        f.debug_struct("IcebergDeltaWriteExec")
            .field("data_location", &self.task.common.data_location)
            .field("operation_id", &self.task.common.operation_id)
            .field("file_granularity", &self.task.file_granularity)
            .field("partition_id", &self.task.partition_id)
            .field("task_attempt_id", &self.task.task_attempt_id)
            .finish()
    }
}

impl DisplayAs for IcebergDeltaWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "IcebergDeltaWriteExec: data_location={}, operation_id={}",
            self.task.common.data_location, self.task.common.operation_id
        )
    }
}

fn build_output_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("iceberg_delta_payload", DataType::Binary, false),
        Field::new("written_file_locations", DataType::Binary, false),
    ]))
}

type DeleteWriter = SortingPositionOnlyDeleteWriter<
    ParquetWriterBuilder,
    TrackingLocationGenerator,
    DefaultFileNameGenerator,
>;

impl DeltaWriteTask {
    /// The returned [`AbortOnDrop`] is still armed: the caller owns cleanup until the JVM
    /// acknowledges the output.
    async fn run(
        &self,
        mut input: SendableRecordBatchStream,
        write_time: Time,
        reservation: MemoryReservation,
    ) -> DFResult<(IcebergDeltaTaskPayload, AbortOnDrop)> {
        let partition_id = self.partition_id.ok_or_else(|| {
            DataFusionError::Internal("IcebergDeltaWrite executed without a partition_id".into())
        })?;
        let task_attempt_id = self.task_attempt_id.ok_or_else(|| {
            DataFusionError::Internal("IcebergDeltaWrite executed without a task_attempt_id".into())
        })?;
        let catalog_properties = self.common.catalog_properties.clone().into_iter().collect();
        let file_io = load_file_io(
            &catalog_properties,
            &self.common.data_location,
            &self.common.catalog_name,
            AccessMode::Write,
        )?;
        let file_names = DefaultFileNameGenerator::new(
            file_name_prefix(partition_id, task_attempt_id, &self.common.operation_id),
            Some("deletes".to_string()),
            DataFileFormat::Parquet,
        );
        let locations = TrackingLocationGenerator::new(self.location_generator(None)?);
        let mut abort_guard = AbortOnDrop::new(file_io.clone(), locations.clone());

        let mut router = DeleteRouter {
            task: self,
            file_io,
            file_names,
            locations,
            batch_schema: Arc::new(
                schema_to_arrow_schema(&position_delete_schema()).map_err(iceberg_err)?,
            ),
            files: HashMap::new(),
            writers: Vec::new(),
            writer_by_partition: HashMap::new(),
            memory_size: 0,
        };
        let written = async {
            while let Some(batch) = input.try_next().await? {
                let _timer = write_time.timer();
                router.route(&batch).await?;
                reservation.try_resize(router.memory_size)?;
            }
            let _timer = write_time.timer();
            router.close(&reservation).await
        }
        .await;
        match written {
            Ok(payload) => Ok((payload, abort_guard)),
            Err(e) => {
                abort_guard.abort().await;
                Err(e)
            }
        }
    }

    fn location_generator(
        &self,
        spec: Option<&DeltaPartitionSpec>,
    ) -> DFResult<CometLocationGenerator> {
        let unpartitioned = PartitionSpec::unpartition_spec();
        CometLocationGenerator::try_new(
            self.common.data_location.clone(),
            spec.map_or(&unpartitioned, |spec| &spec.spec),
            &self.iceberg_schema,
        )
        .map_err(iceberg_err)
    }

    /// Loads a delete file that this task's output replaces. It can be older than the write's data
    /// location, so it is read as a scan would read it.
    async fn load_deletes(
        &self,
        data_file_path: &str,
        delete_file: &IcebergRewritableDeleteFile,
    ) -> DFResult<DeleteVector> {
        let common = &self.common;
        let file_io = load_file_io(
            &common.catalog_properties.clone().into_iter().collect(),
            &delete_file.file_path,
            &common.catalog_name,
            AccessMode::Read,
        )?;
        let task = FileScanTaskDeleteFile::builder()
            .with_file_path(delete_file.file_path.clone())
            .with_file_size_in_bytes(delete_file.file_size_in_bytes)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(delete_file.partition_spec_id)
            .build()
            .map_err(iceberg_err)?;
        load_file_scoped_position_deletes(&file_io, &task, data_file_path)
            .await
            .map_err(iceberg_err)
    }

    fn spec(&self, spec_id: i32) -> DFResult<&DeltaPartitionSpec> {
        self.specs.get(&spec_id).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Iceberg position delta row has unknown partition spec {spec_id}"
            ))
        })
    }
}

/// Sends each deleted row to the iceberg-rust writer of its delete file: one per data file, or one
/// per spec and partition. The writers sort and de-duplicate, and open no file until they close.
struct DeleteRouter<'a> {
    task: &'a DeltaWriteTask,
    file_io: FileIO,
    file_names: DefaultFileNameGenerator,
    locations: TrackingLocationGenerator,
    batch_schema: SchemaRef,
    /// The data files seen so far, by path.
    files: HashMap<String, RoutedFile>,
    writers: Vec<RoutedWriter>,
    /// Unused when every data file has a writer of its own.
    writer_by_partition: HashMap<(i32, IcebergStruct), usize>,
    memory_size: usize,
}

struct RoutedWriter {
    inner: DeleteWriter,
    spec_id: i32,
    /// The one data file whose deletes this writer takes, with FILE granularity.
    data_file: Option<String>,
    memory_size: usize,
}

/// A data file has one spec and one partition, so its writer is looked up for its first row only.
struct RoutedFile {
    spec_id: i32,
    writer: usize,
    num_positions: u64,
    max_position: u64,
}

impl RoutedFile {
    /// Counts positions added to the file's writer, and returns by how much
    /// [`memory_size`](Self::memory_size) grew.
    fn add(&mut self, path: &str, num_positions: u64, max_position: u64) -> usize {
        let before = match self.num_positions {
            0 => 0,
            _ => self.memory_size(path),
        };
        self.num_positions += num_positions;
        self.max_position = self.max_position.max(max_position);
        self.memory_size(path) - before
    }

    /// An estimate from above of what a writer holds for this file, because roaring bitmaps do not
    /// report their size. A bitmap keeps up to 64Ki positions per container, at up to two bytes
    /// each, in a vector that may have grown to twice what it holds.
    fn memory_size(&self, path: &str) -> usize {
        const CONTAINER_OVERHEAD: u64 = 48;
        const BYTES_PER_POSITION: u64 = 4;
        let containers = self.num_positions.min((self.max_position >> 16) + 1);
        size_of::<Self>()
            // The path is a key here and in the writer.
            + 2 * (size_of::<String>() + path.len())
            + (self.num_positions * BYTES_PER_POSITION + containers * CONTAINER_OVERHEAD) as usize
    }
}

impl DeleteRouter<'_> {
    async fn route(&mut self, batch: &RecordBatch) -> DFResult<()> {
        let operations = required_column(batch, OPERATION, &DataType::Int32)?;
        let operations = operations.as_primitive::<Int32Type>();
        if let Some(other) = operations
            .values()
            .iter()
            .find(|&&op| op != DELETE_OPERATION)
        {
            return Err(DataFusionError::Internal(format!(
                "Native Iceberg position delta write does not support operation {other}"
            )));
        }
        let paths = required_column(batch, FILE_PATH, &DataType::Utf8)?;
        let positions = required_column(batch, POSITION, &DataType::Int64)?;
        let spec_ids = required_column(batch, SPEC_ID, &DataType::Int32)?;
        let partitions = batch.column(PARTITION).as_struct_opt().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Iceberg _partition column is a {}, not a struct",
                batch.column(PARTITION).data_type()
            ))
        })?;
        let deletes = RecordBatch::try_new(
            Arc::clone(&self.batch_schema),
            vec![Arc::clone(&paths), Arc::clone(&positions)],
        )?;
        let paths = paths.as_string::<i32>();
        let positions = positions.as_primitive::<Int64Type>().values();
        let spec_ids = spec_ids.as_primitive::<Int32Type>().values();

        // Rows of one data file usually arrive together, so route a run of them at once.
        let mut start = 0;
        while start < batch.num_rows() {
            let path = paths.value(start);
            let spec_id = spec_ids[start];
            let end = (start + 1..batch.num_rows())
                .find(|&row| paths.value(row) != path || spec_ids[row] != spec_id)
                .unwrap_or(batch.num_rows());
            if !self.files.contains_key(path) {
                let partition = self.task.spec(spec_id)?.partition(partitions, start)?;
                let writer = self.writer_for(path, spec_id, partition).await?;
                self.files.insert(
                    path.to_string(),
                    RoutedFile {
                        spec_id,
                        writer,
                        num_positions: 0,
                        max_position: 0,
                    },
                );
            }
            let file = self.files.get_mut(path).unwrap();
            if file.spec_id != spec_id {
                return Err(DataFusionError::Internal(format!(
                    "Iceberg data file {path} has rows of partition specs {} and {spec_id}",
                    file.spec_id
                )));
            }
            let max_position = positions[start..end].iter().copied().max().unwrap_or(0);
            let writer = &mut self.writers[file.writer];
            writer
                .inner
                .write(deletes.slice(start, end - start))
                .await
                .map_err(iceberg_err)?;
            let growth = file.add(path, (end - start) as u64, max_position as u64);
            writer.memory_size += growth;
            self.memory_size += growth;
            start = end;
        }
        Ok(())
    }

    async fn writer_for(
        &mut self,
        path: &str,
        spec_id: i32,
        partition: IcebergStruct,
    ) -> DFResult<usize> {
        let index = self.writers.len();
        if !self.task.file_granularity {
            let existing = *self
                .writer_by_partition
                .entry((spec_id, partition.clone()))
                .or_insert(index);
            if existing < index {
                return Ok(existing);
            }
        }
        let spec = self.task.spec(spec_id)?;
        let rolling_builder = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(
                self.task.writer_properties.clone(),
                position_delete_schema(),
            ),
            self.task.target_file_size,
            self.file_io.clone(),
            self.locations
                .sharing_locations(self.task.location_generator(Some(spec))?),
            self.file_names.clone(),
        );
        let writer = SortingPositionOnlyDeleteWriterBuilder::new(rolling_builder)
            .build(Some(PartitionKey::new(
                spec.spec.as_ref().clone(),
                Arc::clone(&self.task.iceberg_schema),
                partition,
            )))
            .await
            .map_err(iceberg_err)?;
        self.writers.push(RoutedWriter {
            inner: writer,
            spec_id,
            data_file: self.task.file_granularity.then(|| path.to_string()),
            memory_size: 0,
        });
        Ok(index)
    }

    /// Writes the delete files one writer at a time, giving back each writer's memory before the
    /// next one loads the deletes it rewrites.
    async fn close(mut self, reservation: &MemoryReservation) -> DFResult<IcebergDeltaTaskPayload> {
        let mut rewritten_delete_files = Vec::new();
        let mut files_by_spec: BTreeMap<i32, Vec<DataFile>> = BTreeMap::new();
        for mut writer in std::mem::take(&mut self.writers) {
            if let Some(path) = &writer.data_file {
                let delete_files = self.task.rewritable_deletes.get(path);
                for delete_file in delete_files.map_or(&[][..], Vec::as_slice) {
                    let positions = self.task.load_deletes(path, delete_file).await?;
                    if let Some(max_position) = positions.iter().last() {
                        let file = self.files.get_mut(path).unwrap();
                        let growth = file.add(path, positions.len(), max_position);
                        writer.memory_size += growth;
                        self.memory_size += growth;
                        reservation.try_resize(self.memory_size)?;
                    }
                    writer.inner.merge(path, positions).map_err(iceberg_err)?;
                    rewritten_delete_files.push(delete_file.file_path.clone());
                }
            }
            files_by_spec
                .entry(writer.spec_id)
                .or_default()
                .extend(writer.inner.close().await.map_err(iceberg_err)?);
            self.memory_size -= writer.memory_size;
            reservation.try_resize(self.memory_size)?;
        }
        let mut delete_manifests = Vec::with_capacity(files_by_spec.len());
        for (partition_spec_id, files) in files_by_spec {
            let manifest = encode_files_as_manifest(
                files,
                ManifestContentType::Deletes,
                Arc::clone(&self.task.iceberg_schema),
                Arc::clone(&self.task.spec(partition_spec_id)?.spec),
                self.task.partition_id,
                self.task.task_attempt_id,
                &self.task.common.operation_id,
            )
            .await?;
            delete_manifests.push(IcebergDeleteManifest {
                partition_spec_id,
                manifest,
            });
        }
        let mut referenced_data_files: Vec<_> = self.files.into_keys().collect();
        referenced_data_files.sort_unstable();
        Ok(IcebergDeltaTaskPayload {
            delete_manifests,
            referenced_data_files,
            rewritten_delete_files,
        })
    }
}

/// A partition spec of the table, and where its fields are in the `_partition` column.
struct DeltaPartitionSpec {
    spec: PartitionSpecRef,
    partition_type: StructType,
    /// `partition_type` as Arrow fields.
    partition_fields: Fields,
    partition_ordinals: Vec<usize>,
}

impl DeltaPartitionSpec {
    fn try_new(
        spec_json: &str,
        partition_ordinals: Vec<u32>,
        schema: &IcebergSchemaRef,
    ) -> DFResult<Self> {
        let spec = parse_partition_spec(spec_json)?;
        // As in `CometLocationGenerator`, an unpartitioned spec can hold `void` fields whose
        // source column is gone, so its partition type may not resolve and is not needed.
        if spec.is_unpartitioned() {
            return Ok(Self {
                spec,
                partition_type: StructType::new(vec![]),
                partition_fields: Fields::empty(),
                partition_ordinals: vec![],
            });
        }
        let partition_type = spec.partition_type(schema).map_err(iceberg_err)?;
        if partition_ordinals.len() != partition_type.fields().len() {
            return Err(DataFusionError::Internal(format!(
                "IcebergDeltaWrite has {} partition ordinals for the {} fields of spec {}",
                partition_ordinals.len(),
                partition_type.fields().len(),
                spec.spec_id()
            )));
        }
        let DataType::Struct(partition_fields) =
            type_to_arrow_type(&Type::Struct(partition_type.clone())).map_err(iceberg_err)?
        else {
            return Err(DataFusionError::Internal(
                "Iceberg partition type is not an Arrow struct".into(),
            ));
        };
        Ok(Self {
            spec,
            partition_type,
            partition_fields,
            partition_ordinals: partition_ordinals.into_iter().map(|o| o as usize).collect(),
        })
    }

    /// Reads this spec's partition values out of row `row` of the `_partition` column.
    fn partition(&self, unified: &StructArray, row: usize) -> DFResult<IcebergStruct> {
        if self.spec.is_unpartitioned() {
            return Ok(IcebergStruct::empty());
        }
        if unified.is_null(row) {
            return Err(DataFusionError::Internal(format!(
                "Iceberg position delta row has a NULL _partition for spec {}",
                self.spec.spec_id()
            )));
        }
        let columns = self
            .partition_ordinals
            .iter()
            .zip(self.partition_fields.iter())
            .map(|(&ordinal, field)| {
                let column = unified.columns().get(ordinal).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "IcebergDeltaWrite partition ordinal {ordinal} is out of range"
                    ))
                })?;
                cast(&column.slice(row, 1), field.data_type())
            })
            .collect::<DFResult<Vec<_>>>()?;
        let partition: ArrayRef = Arc::new(StructArray::try_new(
            self.partition_fields.clone(),
            columns,
            None,
        )?);
        let literals =
            arrow_struct_to_literal(&partition, &self.partition_type).map_err(iceberg_err)?;
        match literals.into_iter().next().flatten() {
            Some(Literal::Struct(partition)) => Ok(partition),
            other => Err(DataFusionError::Internal(format!(
                "Iceberg partition values converted to {other:?} rather than a struct"
            ))),
        }
    }
}

/// Column `index` as `data_type`, failing on a NULL.
fn required_column(batch: &RecordBatch, index: usize, data_type: &DataType) -> DFResult<ArrayRef> {
    let column = cast(batch.column(index), data_type)?;
    if column.null_count() > 0 {
        return Err(DataFusionError::Internal(format!(
            "Iceberg position delta input has a NULL in column {}",
            batch.schema().field(index).name()
        )));
    }
    Ok(column)
}

/// Fails on a value `data_type` cannot hold, where Arrow's default cast writes a NULL.
fn cast(column: &ArrayRef, data_type: &DataType) -> DFResult<ArrayRef> {
    let options = arrow::compute::CastOptions {
        safe: false,
        ..Default::default()
    };
    arrow::compute::cast_with_options(column, data_type, &options).map_err(DataFusionError::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;

    use arrow::array::{Int32Array, Int64Array, StringArray};
    use arrow::buffer::NullBuffer;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_comet_proto::spark_operator::{
        CompressionCodec, IcebergDeltaPartitionSpec, IcebergParquetWriteSettings,
        IcebergRewritableDeletes,
    };
    use futures::StreamExt;
    use iceberg::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;
    use iceberg::spec::{Datum, Manifest};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tempfile::TempDir;

    const SCHEMA: &str = r#"{"type":"struct","schema-id":0,"fields":[
        {"id":1,"name":"id","required":false,"type":"int"},
        {"id":2,"name":"region","required":false,"type":"string"}]}"#;
    /// The table was unpartitioned, then partitioned by `id`, then by `region`.
    const UNPARTITIONED: &str = r#"{"spec-id":0,"fields":[]}"#;
    const BY_ID: &str = r#"{"spec-id":1,"fields":[
        {"source-id":1,"field-id":1000,"name":"id","transform":"identity"}]}"#;
    const BY_REGION: &str = r#"{"spec-id":2,"fields":[
        {"source-id":2,"field-id":1001,"name":"region","transform":"identity"}]}"#;

    /// One input row: file, position, spec id, and the `id` and `region` partition values.
    type Row<'a> = (&'a str, i64, i32, Option<i32>, Option<&'a str>);

    fn batch(rows: &[Row]) -> RecordBatch {
        // `_partition` is NULL for the files of an unpartitioned spec.
        let nulls = NullBuffer::from_iter(rows.iter().map(|r| r.2 != 0));
        let partition = StructArray::new(
            vec![
                Field::new("id", DataType::Int32, true),
                Field::new("region", DataType::Utf8, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.3))),
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.4))),
            ],
            Some(nulls),
        );
        RecordBatch::try_from_iter(vec![
            (
                "__row_operation",
                Arc::new(Int32Array::from(vec![DELETE_OPERATION; rows.len()])) as ArrayRef,
            ),
            (
                "_file",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            ),
            (
                "_pos",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "_spec_id",
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.2))),
            ),
            ("_partition", Arc::new(partition)),
        ])
        .unwrap()
    }

    fn proto(dir: &TempDir, granularity: IcebergDeleteGranularity) -> IcebergDeltaWrite {
        let spec = |json: &str, partition_ordinals: Vec<u32>| IcebergDeltaPartitionSpec {
            partition_spec_json: json.to_string(),
            partition_ordinals,
        };
        IcebergDeltaWrite {
            common: Some(IcebergWriteCommon {
                iceberg_schema_json: SCHEMA.to_string(),
                data_location: format!("file://{}", dir.path().display()),
                operation_id: "op".to_string(),
                ..Default::default()
            }),
            delete_parquet_settings: Some(IcebergParquetWriteSettings {
                compression: CompressionCodec::None as i32,
                row_group_size_bytes: 128 * 1024 * 1024,
                page_size_bytes: 1024 * 1024,
                dict_size_bytes: 2 * 1024 * 1024,
                page_row_limit: 20_000,
                ..Default::default()
            }),
            target_delete_file_size_bytes: 64 * 1024 * 1024,
            delete_granularity: granularity as i32,
            partition_specs: vec![
                spec(UNPARTITIONED, vec![]),
                spec(BY_ID, vec![0]),
                spec(BY_REGION, vec![1]),
            ],
            rewritable_deletes: vec![],
            partition_id: Some(3),
            task_attempt_id: Some(7),
        }
    }

    fn execute(
        proto: IcebergDeltaWrite,
        batches: Vec<RecordBatch>,
        context: Arc<TaskContext>,
    ) -> SendableRecordBatchStream {
        let schema = batches[0].schema();
        let input = MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap();
        IcebergDeltaWriteExec::try_new(input, proto)
            .unwrap()
            .execute(0, context)
            .unwrap()
    }

    fn context_with_memory(bytes: usize) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(bytes)))
            .build_arc()
            .unwrap();
        Arc::new(TaskContext::default().with_runtime(runtime))
    }

    async fn run(proto: IcebergDeltaWrite, batches: Vec<RecordBatch>) -> IcebergDeltaTaskPayload {
        let output: Vec<_> = execute(proto, batches, Arc::new(TaskContext::default()))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].num_rows(), 1);
        IcebergDeltaTaskPayload::decode(output[0].column(0).as_binary::<i32>().value(0)).unwrap()
    }

    async fn run_err(proto: IcebergDeltaWrite, batch: RecordBatch) -> String {
        execute(proto, vec![batch], Arc::new(TaskContext::default()))
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string()
    }

    fn read_deletes(file: &DataFile) -> Vec<(String, i64)> {
        let path = file.file_path().strip_prefix("file://").unwrap();
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let paths = batch.column(0).as_string::<i32>();
                let positions = batch.column(1).as_primitive::<Int64Type>();
                (0..batch.num_rows())
                    .map(|i| (paths.value(i).to_string(), positions.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// A delete file's spec id, partition values and rows.
    type DeleteFile = (i32, Vec<Option<Literal>>, Vec<(String, i64)>);

    fn delete_files(payload: &IcebergDeltaTaskPayload) -> Vec<DeleteFile> {
        let mut files: Vec<DeleteFile> = payload
            .delete_manifests
            .iter()
            .flat_map(|encoded| {
                let manifest = Manifest::parse_avro(&encoded.manifest).unwrap();
                assert_eq!(manifest.metadata().content(), &ManifestContentType::Deletes);
                assert_eq!(
                    manifest.metadata().partition_spec().spec_id(),
                    encoded.partition_spec_id
                );
                manifest
                    .entries()
                    .iter()
                    .map(|entry| {
                        let file = entry.data_file();
                        assert_eq!(file.content_type(), DataContentType::PositionDeletes);
                        let rows = read_deletes(file);
                        assert_eq!(file.record_count(), rows.len() as u64);
                        let partition = file.partition().iter().map(|v| v.cloned()).collect();
                        (encoded.partition_spec_id, partition, rows)
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        files.sort_by(|a, b| (a.0, &a.2).cmp(&(b.0, &b.2)));
        files
    }

    fn rows(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
        rows.iter().map(|(p, pos)| (p.to_string(), *pos)).collect()
    }

    fn num_files(dir: &TempDir) -> usize {
        fn count(path: &std::path::Path) -> usize {
            std::fs::read_dir(path)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .map(|p| if p.is_dir() { count(&p) } else { 1 })
                .sum()
        }
        count(dir.path())
    }

    /// Unsorted input, a repeated position, a file split over batches, and all three specs.
    fn mixed_input() -> Vec<RecordBatch> {
        vec![
            batch(&[
                ("r2", 9, 2, None, Some("us")),
                ("r2", 4, 2, None, Some("us")),
                ("i1", 5, 1, Some(10), None),
                ("u1", 1 << 33, 0, None, None),
            ]),
            batch(&[
                ("r1", 0, 2, None, Some("us")),
                ("r2", 1, 2, None, Some("us")),
                ("r2", 9, 2, None, Some("us")),
                ("r3", 2, 2, None, None),
                ("u1", 3, 0, None, None),
            ]),
        ]
    }

    #[tokio::test]
    async fn file_granularity_writes_one_sorted_file_per_data_file() {
        let dir = TempDir::new().unwrap();
        let payload = run(proto(&dir, IcebergDeleteGranularity::File), mixed_input()).await;
        let us = || vec![Some(Literal::string("us"))];
        assert_eq!(
            delete_files(&payload),
            vec![
                (0, vec![], rows(&[("u1", 3), ("u1", 1 << 33)])),
                (1, vec![Some(Literal::int(10))], rows(&[("i1", 5)])),
                (2, us(), rows(&[("r1", 0)])),
                (2, us(), rows(&[("r2", 1), ("r2", 4), ("r2", 9)])),
                (2, vec![None], rows(&[("r3", 2)])),
            ]
        );
        assert_eq!(
            payload.referenced_data_files,
            vec!["i1", "r1", "r2", "r3", "u1"]
        );
    }

    #[tokio::test]
    async fn partition_granularity_writes_one_sorted_file_per_partition() {
        let dir = TempDir::new().unwrap();
        let payload = run(
            proto(&dir, IcebergDeleteGranularity::Partition),
            mixed_input(),
        )
        .await;
        assert_eq!(
            delete_files(&payload),
            vec![
                (0, vec![], rows(&[("u1", 3), ("u1", 1 << 33)])),
                (1, vec![Some(Literal::int(10))], rows(&[("i1", 5)])),
                (
                    2,
                    vec![Some(Literal::string("us"))],
                    rows(&[("r1", 0), ("r2", 1), ("r2", 4), ("r2", 9)])
                ),
                (2, vec![None], rows(&[("r3", 2)])),
            ]
        );
    }

    #[tokio::test]
    async fn file_scoped_deletes_of_touched_data_files_are_rewritten() {
        let dir = TempDir::new().unwrap();
        let first = run(
            proto(&dir, IcebergDeleteGranularity::File),
            vec![batch(&[
                ("a", 5, 0, None, None),
                ("a", 1, 0, None, None),
                ("b", 7, 0, None, None),
            ])],
        )
        .await;
        let manifest = Manifest::parse_avro(&first.delete_manifests[0].manifest).unwrap();
        let rewritable_deletes: Vec<_> = ["a", "b"]
            .iter()
            .zip(manifest.entries())
            .map(|(path, entry)| IcebergRewritableDeletes {
                data_file_path: path.to_string(),
                delete_files: vec![IcebergRewritableDeleteFile {
                    file_path: entry.file_path().to_string(),
                    file_size_in_bytes: entry.data_file().file_size_in_bytes(),
                    partition_spec_id: 0,
                }],
            })
            .collect();

        let mut second = proto(&dir, IcebergDeleteGranularity::File);
        second.common.as_mut().unwrap().operation_id = "op2".to_string();
        second.rewritable_deletes = rewritable_deletes.clone();
        let payload = run(
            second,
            vec![batch(&[("a", 3, 0, None, None), ("c", 2, 0, None, None)])],
        )
        .await;
        // `b` has no newly deleted row, so its delete file stays.
        assert_eq!(
            delete_files(&payload),
            vec![
                (0, vec![], rows(&[("a", 1), ("a", 3), ("a", 5)])),
                (0, vec![], rows(&[("c", 2)])),
            ]
        );
        assert_eq!(
            payload.rewritten_delete_files,
            vec![rewritable_deletes[0].delete_files[0].file_path.clone()]
        );
    }

    #[tokio::test]
    async fn delete_files_are_named_and_placed_like_iceberg_java() {
        let dir = TempDir::new().unwrap();
        let input = vec![batch(&[("r1", 0, 2, None, Some("us"))])];
        run(proto(&dir, IcebergDeleteGranularity::File), input).await;
        let path = dir
            .path()
            .join("region=us")
            .join("00003-00007-op-00000-deletes.parquet");
        assert!(path.exists());
    }

    #[tokio::test]
    async fn delete_files_roll_at_the_target_size() {
        let dir = TempDir::new().unwrap();
        let mut proto = proto(&dir, IcebergDeleteGranularity::File);
        proto.target_delete_file_size_bytes = 1;
        let input: Vec<_> = (0..2500).map(|pos| ("u1", pos, 0, None, None)).collect();
        let payload = run(proto, vec![batch(&input)]).await;
        let sizes: Vec<_> = delete_files(&payload).iter().map(|f| f.2.len()).collect();
        assert_eq!(sizes, vec![1000, 1000, 500]);
    }

    #[tokio::test]
    async fn no_rows_write_no_files() {
        let dir = TempDir::new().unwrap();
        let payload = run(
            proto(&dir, IcebergDeleteGranularity::File),
            vec![batch(&[])],
        )
        .await;
        assert_eq!(payload, IcebergDeltaTaskPayload::default());
        assert_eq!(num_files(&dir), 0);
    }

    #[tokio::test]
    async fn unsupported_input_fails_the_task() {
        let dir = TempDir::new().unwrap();
        let proto = || proto(&dir, IcebergDeleteGranularity::File);

        let valid = batch(&[("u1", 1, 0, None, None)]);
        let mut columns = valid.columns().to_vec();
        columns[OPERATION] = Arc::new(Int32Array::from(vec![3]));
        let insert = RecordBatch::try_new(valid.schema(), columns).unwrap();
        assert!(run_err(proto(), insert)
            .await
            .contains("does not support operation 3"));

        for (rows, message) in [
            (
                batch(&[("u1", 1, 9, None, None)]),
                "unknown partition spec 9",
            ),
            (batch(&[("u1", -1, 0, None, None)]), "negative position"),
            (
                batch(&[("a", 1, 0, None, None), ("a", 2, 1, Some(1), None)]),
                "rows of partition specs 0 and 1",
            ),
        ] {
            let error = run_err(proto(), rows).await;
            assert!(error.contains(message), "{error}");
        }
    }

    #[tokio::test]
    async fn buffered_deletes_are_charged_to_the_memory_pool() {
        let dir = TempDir::new().unwrap();
        let input: Vec<_> = (0..10_000).map(|pos| ("u1", pos, 0, None, None)).collect();
        let error = execute(
            proto(&dir, IcebergDeleteGranularity::File),
            vec![batch(&input)],
            context_with_memory(10_000),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
        assert!(matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert_eq!(num_files(&dir), 0);
    }

    #[tokio::test]
    async fn rewritten_deletes_are_charged_to_the_memory_pool() {
        let dir = TempDir::new().unwrap();
        let existing: Vec<_> = (0..10_000).map(|pos| ("a", pos, 0, None, None)).collect();
        let first = run(
            proto(&dir, IcebergDeleteGranularity::File),
            vec![batch(&existing)],
        )
        .await;
        let manifest = Manifest::parse_avro(&first.delete_manifests[0].manifest).unwrap();
        let entry = &manifest.entries()[0];
        let mut second = proto(&dir, IcebergDeleteGranularity::File);
        second.common.as_mut().unwrap().operation_id = "op2".to_string();
        second.rewritable_deletes = vec![IcebergRewritableDeletes {
            data_file_path: "a".to_string(),
            delete_files: vec![IcebergRewritableDeleteFile {
                file_path: entry.file_path().to_string(),
                file_size_in_bytes: entry.data_file().file_size_in_bytes(),
                partition_spec_id: 0,
            }],
        }];
        let error = execute(
            second,
            vec![batch(&[("a", 20_000, 0, None, None)])],
            context_with_memory(10_000),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
        assert!(matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert_eq!(num_files(&dir), 1, "only the existing delete file is left");
    }

    /// iceberg-java recognizes a file-scoped delete file by the equal bounds of its `file_path`.
    #[tokio::test]
    async fn file_scoped_deletes_have_equal_path_bounds() {
        let dir = TempDir::new().unwrap();
        let path = format!("s3://bucket/{}/data.parquet", "long-directory/".repeat(20));
        let payload = run(
            proto(&dir, IcebergDeleteGranularity::File),
            vec![batch(&[
                (&path, 1, 0, None, None),
                (&path, 2, 0, None, None),
            ])],
        )
        .await;
        let manifest = Manifest::parse_avro(&payload.delete_manifests[0].manifest).unwrap();
        let file = manifest.entries()[0].data_file();
        let expected = Some(Datum::string(&path));
        for bounds in [file.lower_bounds(), file.upper_bounds()] {
            assert_eq!(
                bounds.get(&RESERVED_FIELD_ID_DELETE_FILE_PATH),
                expected.as_ref()
            );
        }
    }

    /// Dropping the source column of an `identity` field loses the type of its partition values, so
    /// the delete file could not carry the one its data file has.
    #[tokio::test]
    async fn partition_value_of_unknown_type_fails_the_task() {
        let dir = TempDir::new().unwrap();
        let mut proto = proto(&dir, IcebergDeleteGranularity::File);
        proto.partition_specs = vec![IcebergDeltaPartitionSpec {
            partition_spec_json: BY_ID.replace("\"source-id\":1,", "\"source-id\":99,"),
            partition_ordinals: vec![0],
        }];
        run_err(proto, batch(&[("a", 1, 1, Some(10), None)])).await;
        assert_eq!(num_files(&dir), 0);
    }

    #[tokio::test]
    async fn files_are_deleted_unless_the_jvm_polls_past_the_output() {
        for acknowledge in [false, true] {
            let dir = TempDir::new().unwrap();
            let mut stream = execute(
                proto(&dir, IcebergDeleteGranularity::File),
                mixed_input(),
                Arc::new(TaskContext::default()),
            );
            assert!(stream.next().await.unwrap().is_ok());
            assert_eq!(num_files(&dir), 5);
            if acknowledge {
                assert!(stream.next().await.is_none());
            }
            drop(stream);
            if acknowledge {
                assert_eq!(num_files(&dir), 5);
            } else {
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while num_files(&dir) > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("an unacknowledged output must delete its files");
            }
        }
    }

    #[tokio::test]
    async fn a_failed_write_deletes_the_files_it_already_wrote() {
        let dir = TempDir::new().unwrap();
        // The second file's partition directory cannot be created, because a file has its name.
        std::fs::write(dir.path().join("region=us"), b"").unwrap();
        let input = batch(&[("a", 1, 0, None, None), ("b", 1, 2, None, Some("us"))]);
        run_err(proto(&dir, IcebergDeleteGranularity::File), input).await;
        assert_eq!(num_files(&dir), 1, "only the blocking file is left");
    }
}
