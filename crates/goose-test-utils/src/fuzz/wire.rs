// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Distributed wire decoding: RPC messages, row vector chunks, and plan, expression, schema,
//! scalar, type, sink, partitioning, and profile codecs.
//!
//! The first input byte selects the decoder and the remaining bytes are its payload. Every value
//! that decodes must re-encode to bytes that decode again and re-encode identically.

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::OnceLock;

use goose_dataframe::SessionContext;
use goose_exec::DistributedError;
use goose_exec::ExecutionProfileNode;
use goose_exec::ProfileOperatorKind;
use goose_exec::distributed::protocol::BufReader;
use goose_exec::distributed::protocol::BufWriter;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::protocol::decode_datatype;
use goose_exec::distributed::protocol::decode_expr;
use goose_exec::distributed::protocol::decode_partitioning;
use goose_exec::distributed::protocol::decode_physical_plan;
use goose_exec::distributed::protocol::decode_profile_node;
use goose_exec::distributed::protocol::decode_scalar;
use goose_exec::distributed::protocol::decode_schema;
use goose_exec::distributed::protocol::decode_sink_spec;
use goose_exec::distributed::protocol::encode_datatype;
use goose_exec::distributed::protocol::encode_expr;
use goose_exec::distributed::protocol::encode_partitioning;
use goose_exec::distributed::protocol::encode_physical_plan;
use goose_exec::distributed::protocol::encode_profile_node;
use goose_exec::distributed::protocol::encode_scalar;
use goose_exec::distributed::protocol::encode_schema;
use goose_exec::distributed::protocol::encode_sink_spec;
use goose_io::ensure_wire_chunk_compression;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_ir::runtime::SimClock;
use goose_vector::QueryDeadline;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk_compressed;

use crate::fuzz::goose_file::seed_batch;

const MESSAGE: u8 = 0;
const CHUNK: u8 = 1;
const PLAN: u8 = 2;
const EXPR: u8 = 3;
const SCHEMA: u8 = 4;
const SCALAR: u8 = 5;
const DATATYPE: u8 = 6;
const SINK: u8 = 7;
const PARTITIONING: u8 = 8;
const PROFILE: u8 = 9;
pub const DECODERS: u8 = 10;
/// Rows in the seed chunk; enough for dictionary and run encodings.
const WIRE_SEED_ROWS: usize = 300;

type Decoded<T> = exn::Result<T, DistributedError>;

// Deadlines serialize as remaining milliseconds. Keep time fixed across both codecs.
static MESSAGE_CONTEXT: LazyLock<Arc<GlobalContext>> = LazyLock::new(|| {
    GlobalContext::isolated()
        .monotonic_clock(Arc::new(SimClock::default()))
        .build()
});

/// Decodes `data[1..]` with the decoder selected by `data[0]`.
pub fn fuzz_once(data: &[u8]) {
    let _ = check_round_trip(data);
}

/// Return the initial decode error. Any failure after a successful decode is a bug.
pub fn check_round_trip(data: &[u8]) -> Decoded<()> {
    let Some((&selector, payload)) = data.split_first() else {
        exn::bail!(DistributedError::data_corruption("missing wire selector"));
    };
    ensure_wire_chunk_compression();
    match selector % DECODERS {
        MESSAGE => {
            let _clock = MESSAGE_CONTEXT.enter();
            let message = WireMessage::decode(payload)?;
            let encoded = message.encode();
            let again = WireMessage::decode(&encoded)
                .unwrap_or_else(|err| panic!("re-encoded {message:?} does not decode: {err}"));
            assert_eq!(again.encode(), encoded, "unstable encoding of {message:?}");
            Ok(())
        }
        CHUNK => {
            let batches =
                decode_row_vector_chunk(payload).map_err(DistributedError::from_vector)?;
            let encoded = encode_row_vector_chunk(&batches);
            let again = decode_row_vector_chunk(&encoded)
                .unwrap_or_else(|err| panic!("re-encoded chunk does not decode: {err}"));
            assert_eq!(batches.len(), again.len());
            for (before, after) in batches.iter().zip(&again) {
                assert_eq!(before.schema, after.schema);
                assert_eq!(before.num_rows, after.num_rows);
                assert_eq!(before.active_rows(), after.active_rows());
                for (i, j) in before.active_indices().zip(after.active_indices()) {
                    assert_eq!(before.get_row(i), after.get_row(j));
                }
            }
            assert_eq!(encode_row_vector_chunk(&again), encoded);
            Ok(())
        }
        PLAN => round_trip(payload, decode_physical_plan, encode_physical_plan),
        EXPR => round_trip(payload, decode_expr, encode_expr),
        SCHEMA => round_trip(payload, decode_schema, encode_schema),
        SCALAR => round_trip(payload, decode_scalar, encode_scalar),
        DATATYPE => round_trip(payload, decode_datatype, encode_datatype),
        SINK => round_trip(payload, decode_sink_spec, encode_sink_spec),
        PARTITIONING => round_trip(payload, decode_partitioning, encode_partitioning),
        PROFILE => round_trip(payload, decode_profile_node, encode_profile_node),
        _ => unreachable!("selector is reduced modulo DECODERS"),
    }
}

/// Checks that a successfully decoded value re-encodes to a stable byte form.
fn round_trip<T: std::fmt::Debug>(
    payload: &[u8],
    decode: impl Fn(&mut BufReader) -> Decoded<T>,
    encode: impl Fn(&mut BufWriter, &T),
) -> Decoded<()> {
    let value = decode(&mut BufReader::new(payload))?;
    let encoded = encode_with(&encode, &value);
    let again = decode(&mut BufReader::new(&encoded))
        .unwrap_or_else(|err| panic!("re-encoded {value:?} does not decode: {err}"));
    assert_eq!(
        encode_with(&encode, &again),
        encoded,
        "unstable encoding of {value:?}"
    );
    Ok(())
}

fn encode_with<T>(encode: impl Fn(&mut BufWriter, &T), value: &T) -> Vec<u8> {
    let mut writer = BufWriter::new();
    encode(&mut writer, value);
    writer.buf
}

fn framed(selector: u8, payload: Vec<u8>) -> Vec<u8> {
    let mut input = Vec::with_capacity(payload.len() + 1);
    input.push(selector);
    input.extend(payload);
    input
}

/// Valid encodings for every decoder, including physical plans produced by the planner.
pub fn corpus() -> Vec<Vec<u8>> {
    static CORPUS: OnceLock<Vec<Vec<u8>>> = OnceLock::new();
    CORPUS.get_or_init(build_corpus).clone()
}

fn build_corpus() -> Vec<Vec<u8>> {
    ensure_wire_chunk_compression();
    let (schema, batch) = seed_batch(WIRE_SEED_ROWS);
    let stage = {
        let _clock = MESSAGE_CONTEXT.enter();
        WireMessage::PreparePipelineStage {
            job_id: 1,
            stage_id: 2,
            reserve: true,
            tenant: Default::default(),
            deadline: QueryDeadline::after_ms(Some(250)),
        }
        .encode()
    };
    let sink = SinkSpec::new("out.parquet", SinkFormat::Parquet, SinkWriteMode::Overwrite);
    let partitioning = Partitioning::Hash(vec![col_typed(None, "id", DataType::Int64)], 4);
    let profile = ExecutionProfileNode {
        kind: ProfileOperatorKind::Scan {
            table_name: "t".into(),
        },
        operator: "Scan".into(),
        rf_meta: Default::default(),
        metrics: Default::default(),
        children: Vec::new(),
    };
    let mut corpus = vec![
        framed(MESSAGE, WireMessage::ping().encode()),
        framed(
            MESSAGE,
            WireMessage::error(ErrorCode::DataCorruption, "fuzz seed").encode(),
        ),
        framed(CHUNK, encode_row_vector_chunk(&[batch.slice(0, 40)])),
        framed(
            CHUNK,
            encode_row_vector_chunk_compressed(std::slice::from_ref(&batch)),
        ),
        framed(SCHEMA, encode_with(encode_schema, &schema)),
        framed(MESSAGE, stage),
        framed(SINK, encode_with(encode_sink_spec, &sink)),
        framed(
            PARTITIONING,
            encode_with(encode_partitioning, &partitioning),
        ),
        framed(PROFILE, encode_with(encode_profile_node, &profile)),
    ];
    for field in &schema.fields {
        corpus.push(framed(
            DATATYPE,
            encode_with(encode_datatype, &field.data_type),
        ));
    }
    for value in [
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Utf8("héllo 日本語".into()),
        ScalarValue::Binary(vec![0, 0xFF]),
        ScalarValue::Decimal128(-1, 38, 10),
        ScalarValue::Date32(-1),
        ScalarValue::TimestampMicros(i64::MAX),
    ] {
        corpus.push(framed(SCALAR, encode_with(encode_scalar, &value)));
    }
    let amount = col_typed(Some("t".into()), "amount", DataType::Decimal(18, 2));
    let name = col_typed(None, "name", DataType::Utf8);
    for expr in [
        amount
            .clone()
            .mul(lit(ScalarValue::Int64(3)))
            .gt(lit(ScalarValue::Int64(10))),
        name.eq(lit(ScalarValue::Utf8("goose".into())))
            .or(amount.lte(lit(ScalarValue::Null(DataType::Int64)))),
    ] {
        corpus.push(framed(EXPR, encode_with(encode_expr, &expr)));
    }

    let mut ctx = SessionContext::new();
    ctx.register_memory("t", schema, vec![batch]);
    for sql in [
        "SELECT name, COUNT(*), SUM(amount) FROM t WHERE score > 1 GROUP BY name",
        "SELECT a.id, b.day FROM t a JOIN t b ON a.small = b.small ORDER BY a.id LIMIT 5",
        "SELECT id, SUM(id) OVER (PARTITION BY flag ORDER BY day) FROM t",
        "SELECT DISTINCT upper(name) FROM t UNION ALL SELECT CAST(id AS VARCHAR) FROM t",
    ] {
        let plan = ctx
            .query_logical_plan(sql)
            .and_then(|logical| ctx.physical_query_plan(&logical))
            .unwrap_or_else(|err| panic!("plan seed {sql}: {err}"));
        corpus.push(framed(PLAN, encode_with(encode_physical_plan, &plan)));
    }
    corpus
}
