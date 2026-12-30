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

//! Minimal standalone pull-shuffle verification harness.
//!
//! Isolates downstream active chunk pull (`ReadCommittedChunk` / `ReadCommittedChunks`) over
//! real OS TCP sockets without SQL planning or execution noise. Supports:
//!
//! - `suite` (default): spawns real child `server` processes over loopback TCP and runs:
//!   1. **Matrix A** — reproducing & eliminating the Linux `+40 ms` TCP Nagle + Delayed ACK stall
//!      on both single-chunk (`CommittedChunk` 2-`writev` vs 1-`writev`) and 16-/32-chunk batch
//!      pulls (`1 + 16*2 = 33` slices exceeding a 32-slice `writev` cap vs 160-slice cap).
//!   2. **Matrix B** — medium (`16 MiB`) & large (`128 MiB`) active batch-pull sweep across
//!      `chunk_bytes`, `batch_size`, and `concurrency` (prefetch workers).
//! - `server --listen HOST:PORT --chunk-bytes N [--no-nodelay] [--two-write] [--slice-cap K]`
//! - `client --peer HOST:PORT --total-bytes N --chunk-bytes C --batch-size B --concurrency P
//!   [--no-nodelay] [--iters I]`

use std::io::IoSlice;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use fastant::Instant;
use goose_distributed::partition_store::FetchChunkRequest;
use goose_distributed::partition_store::FetchChunkResponse;
use goose_distributed::partition_store::FetchStatus;
use goose_distributed::protocol::ChunkPayload;
use goose_distributed::protocol::WireMessage;
use goose_distributed::transport::read_frame;
use goose_distributed::transport::write_frame;

#[derive(Clone, Copy)]
struct ServerWriteMode {
    nodelay: bool,
    two_write_single: bool,
    slice_cap: usize,
    use_goose_transport: bool,
}

fn write_slices_capped(
    stream: &mut TcpStream,
    slices: &mut [&[u8]],
    slice_cap: usize,
    syscalls: &AtomicU64,
) -> std::io::Result<()> {
    let cap = slice_cap.clamp(1, 256);
    let mut idx = 0usize;
    while idx < slices.len() {
        if slices[idx].is_empty() {
            idx += 1;
            continue;
        }
        let mut io_slices = [IoSlice::new(&[]); 256];
        let count = (slices.len() - idx).min(cap);
        for (dst, src) in io_slices.iter_mut().zip(&slices[idx..idx + count]) {
            *dst = IoSlice::new(src);
        }
        syscalls.fetch_add(1, Ordering::Relaxed);
        match stream.write_vectored(&io_slices[..count]) {
            Ok(0) => {
                return Err(std::io::Error::from(std::io::ErrorKind::WriteZero));
            }
            Ok(mut n) => {
                while n > 0 && idx < slices.len() {
                    if n >= slices[idx].len() {
                        n -= slices[idx].len();
                        idx += 1;
                    } else {
                        slices[idx] = &slices[idx][n..];
                        n = 0;
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn write_single_response(
    stream: &mut TcpStream,
    chunk: &ChunkPayload,
    mode: ServerWriteMode,
    syscalls: &AtomicU64,
) -> std::io::Result<()> {
    if mode.use_goose_transport {
        syscalls.fetch_add(1, Ordering::Relaxed);
        return write_frame(
            stream,
            &WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::MoreData,
                    next_offset: chunk.len() as u64,
                    chunks: vec![chunk.clone()],
                },
            },
        )
        .map_err(|e| std::io::Error::other(e.to_string()));
    }
    // Wire layout of FetchShuffleChunkReply:
    // [4B frame_len][1B tag=91][8B next_offset][1B status=0][4B count=1][4B payload_len][payload]
    let body: &[u8] = chunk;
    let frame_len = (1 + 8 + 1 + 4 + 4 + body.len()) as u32;
    let mut header = [0u8; 22];
    header[0..4].copy_from_slice(&frame_len.to_le_bytes());
    header[4] = 91; // FETCH_SHUFFLE_CHUNK_REPLY_TAG
    header[5..13].copy_from_slice(&(body.len() as u64).to_le_bytes());
    header[13] = FetchStatus::MoreData.to_wire();
    header[14..18].copy_from_slice(&1u32.to_le_bytes());
    header[18..22].copy_from_slice(&(body.len() as u32).to_le_bytes());
    if mode.two_write_single {
        // Reproduces the legacy 2-writev split in write_payload_parts.
        syscalls.fetch_add(1, Ordering::Relaxed);
        stream.write_all(&header)?;
        syscalls.fetch_add(1, Ordering::Relaxed);
        stream.write_all(body)?;
        Ok(())
    } else {
        let mut slices: [&[u8]; 2] = [&header, body];
        write_slices_capped(stream, &mut slices, mode.slice_cap, syscalls)
    }
}

fn write_batch_response(
    stream: &mut TcpStream,
    chunks: &[ChunkPayload],
    mode: ServerWriteMode,
    syscalls: &AtomicU64,
) -> std::io::Result<()> {
    let total: u64 = chunks.iter().map(|c| c.len() as u64).sum();
    if mode.use_goose_transport {
        syscalls.fetch_add(1, Ordering::Relaxed);
        return write_frame(
            stream,
            &WireMessage::FetchShuffleChunkReply {
                resp: FetchChunkResponse {
                    status: FetchStatus::MoreData,
                    next_offset: total,
                    chunks: chunks.to_vec(),
                },
            },
        )
        .map_err(|e| std::io::Error::other(e.to_string()));
    }
    let mut frame_len = 1usize + 1 + 8 + 4;
    let mut chunk_lens = Vec::with_capacity(chunks.len());
    for c in chunks {
        frame_len += 4 + c.len();
        chunk_lens.push((c.len() as u32).to_le_bytes());
    }
    let mut header = [0u8; 18];
    header[0..4].copy_from_slice(&(frame_len as u32).to_le_bytes());
    header[4] = 91; // FETCH_SHUFFLE_CHUNK_REPLY_TAG
    header[5..13].copy_from_slice(&total.to_le_bytes());
    header[13] = FetchStatus::MoreData.to_wire();
    header[14..18].copy_from_slice(&(chunks.len() as u32).to_le_bytes());
    let mut slices: Vec<&[u8]> = Vec::with_capacity(1 + chunks.len() * 2);
    slices.push(&header);
    for (len_bytes, c) in chunk_lens.iter().zip(chunks.iter()) {
        slices.push(len_bytes);
        if !c.is_empty() {
            slices.push(c);
        }
    }
    write_slices_capped(stream, &mut slices, mode.slice_cap, syscalls)
}

fn run_server(listen: &str, chunk_bytes: usize, mode: ServerWriteMode) {
    let listener = TcpListener::bind(listen).expect("bind pull-shuffle server");
    let bound = listener.local_addr().expect("local addr");
    // Print bound address on stdout for parent harness discovery.
    println!("READY {bound}");
    let _ = std::io::stdout().flush();

    let payload = ChunkPayload::from(
        (0..chunk_bytes)
            .map(|i| ((i * 31 + 17) & 0xFF) as u8)
            .collect::<Vec<u8>>(),
    );
    let syscalls = Arc::new(AtomicU64::new(0));

    for conn in listener.incoming() {
        let Ok(mut stream) = conn else {
            break;
        };
        let _ = stream.set_nodelay(mode.nodelay);
        let payload = payload.clone();
        let syscalls = Arc::clone(&syscalls);
        thread::spawn(move || {
            loop {
                let msg = match read_frame(&mut stream) {
                    Ok(m) => m,
                    Err(_) => break,
                };
                let res = match msg {
                    WireMessage::FetchShuffleChunk { req } => {
                        let count = (req.max_bytes as usize).max(1);
                        if count == 1 {
                            write_single_response(&mut stream, &payload, mode, &syscalls)
                        } else {
                            let chunks = vec![payload.clone(); count];
                            write_batch_response(&mut stream, &chunks, mode, &syscalls)
                        }
                    }
                    WireMessage::Ping { .. } => write_frame(&mut stream, &WireMessage::Ack)
                        .map_err(|e| std::io::Error::other(e.to_string())),
                    _ => break,
                };
                if res.is_err() {
                    break;
                }
            }
        });
    }
}

struct BenchStats {
    rpcs: usize,
    total_bytes: usize,
    elapsed: Duration,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    max_us: f64,
    stalls_ge_30ms: usize,
}

fn run_client_once(
    peer: &str,
    total_chunks: usize,
    batch_size: usize,
    concurrency: usize,
    nodelay: bool,
) -> BenchStats {
    let batches_per_worker = (total_chunks.div_ceil(batch_size)).div_ceil(concurrency);
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);
    for wid in 0..concurrency {
        let peer = peer.to_string();
        handles.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&peer).expect("connect to server");
            let _ = stream.set_nodelay(nodelay);
            // Warmup handshake (one Ping/Ack so TCP slow-start/handshake is outside timing).
            write_frame(&mut stream, &WireMessage::ping()).expect("ping");
            let _ = read_frame(&mut stream).expect("pong");

            let mut lats = Vec::with_capacity(batches_per_worker);
            let mut bytes = 0usize;
            for iter in 0..batches_per_worker {
                let req = WireMessage::FetchShuffleChunk {
                    req: FetchChunkRequest {
                        job_id: 1,
                        exchange_id: 1,
                        attempt_id: 1,
                        partition_id: wid as u16,
                        byte_offset: iter as u64,
                        end_offset: u64::MAX,
                        max_bytes: batch_size as u32,
                        wait_ms: 0,
                        pipelined: false,
                    },
                };
                let s = Instant::now();
                write_frame(&mut stream, &req).expect("write pull req");
                match read_frame(&mut stream).expect("read pull resp") {
                    WireMessage::FetchShuffleChunkReply { resp } => {
                        bytes += resp.chunks.iter().map(|c| c.len()).sum::<usize>();
                    }
                    other => panic!("unexpected pull response: {other:?}"),
                }
                lats.push(s.elapsed().as_secs_f64() * 1e6);
            }
            (lats, bytes)
        }));
    }
    let mut all_lats = Vec::new();
    let mut total_bytes = 0usize;
    for h in handles {
        let (lats, b) = h.join().expect("worker join");
        all_lats.extend(lats);
        total_bytes += b;
    }
    let elapsed = t0.elapsed();
    all_lats.sort_by(|a, b| a.total_cmp(b));
    let pct = |p: f64| -> f64 {
        if all_lats.is_empty() {
            return 0.0;
        }
        let idx = ((all_lats.len() - 1) as f64 * p).round() as usize;
        all_lats[idx]
    };
    let stalls_ge_30ms = all_lats.iter().filter(|&&us| us >= 30_000.0).count();
    BenchStats {
        rpcs: all_lats.len(),
        total_bytes,
        elapsed,
        p50_us: pct(0.50),
        p95_us: pct(0.95),
        p99_us: pct(0.99),
        max_us: *all_lats.last().unwrap_or(&0.0),
        stalls_ge_30ms,
    }
}

struct SpawnedServer {
    addr: String,
    child: Child,
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_server(chunk_bytes: usize, mode: ServerWriteMode) -> SpawnedServer {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.arg("server")
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--chunk-bytes")
        .arg(chunk_bytes.to_string())
        .arg("--slice-cap")
        .arg(mode.slice_cap.to_string());
    if !mode.nodelay {
        cmd.arg("--no-nodelay");
    }
    if mode.two_write_single {
        cmd.arg("--two-write");
    }
    if mode.use_goose_transport {
        cmd.arg("--goose-transport");
    }
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child server");
    let stdout = child.stdout.take().expect("stdout");
    let mut reader = std::io::BufReader::new(stdout);
    let mut line = String::new();
    std::io::BufRead::read_line(&mut reader, &mut line).expect("read READY line");
    let addr = line
        .trim()
        .strip_prefix("READY ")
        .expect("server READY prefix")
        .to_string();
    SpawnedServer { addr, child }
}

fn run_suite() {
    println!(
        "=== Matrix A: Small Pull & Batch-Pull Nagle + Delayed-ACK Verification (Linux TCP) ==="
    );
    println!(
        "{:<46} {:>6} {:>9} {:>9} {:>9} {:>8}",
        "Scenario", "RPCs", "p50(ms)", "p99(ms)", "max(ms)", ">=30ms"
    );
    let cases_a: &[(&str, usize, usize, usize, ServerWriteMode, bool)] = &[
        (
            "1a. single 256B | nodelay=off, 2-writev (old)",
            256,
            1,
            20,
            ServerWriteMode {
                nodelay: false,
                two_write_single: true,
                slice_cap: 32,
                use_goose_transport: false,
            },
            false,
        ),
        (
            "1b. single 256B | nodelay=off, 1-writev",
            256,
            1,
            20,
            ServerWriteMode {
                nodelay: false,
                two_write_single: false,
                slice_cap: 160,
                use_goose_transport: false,
            },
            false,
        ),
        (
            "1c. single 256B | GooseDB fixed (nodelay+1v)",
            256,
            1,
            50,
            ServerWriteMode {
                nodelay: true,
                two_write_single: false,
                slice_cap: 160,
                use_goose_transport: true,
            },
            true,
        ),
        (
            "2a. batch=16x64B (33 slices) | nodelay=off,32",
            64,
            16,
            20 * 16,
            ServerWriteMode {
                nodelay: false,
                two_write_single: false,
                slice_cap: 32,
                use_goose_transport: false,
            },
            false,
        ),
        (
            "2b. batch=16x64B (33 slices) | nodelay=off,160",
            64,
            16,
            20 * 16,
            ServerWriteMode {
                nodelay: false,
                two_write_single: false,
                slice_cap: 160,
                use_goose_transport: false,
            },
            false,
        ),
        (
            "2c. batch=16x64B (33 slices) | GooseDB fixed",
            64,
            16,
            50 * 16,
            ServerWriteMode {
                nodelay: true,
                two_write_single: false,
                slice_cap: 160,
                use_goose_transport: true,
            },
            true,
        ),
        (
            "3a. batch=64x64B (129 slices)| nodelay=off,32",
            64,
            64,
            15 * 64,
            ServerWriteMode {
                nodelay: false,
                two_write_single: false,
                slice_cap: 32,
                use_goose_transport: false,
            },
            false,
        ),
        (
            "3b. batch=64x64B (129 slices)| GooseDB fixed",
            64,
            64,
            50 * 64,
            ServerWriteMode {
                nodelay: true,
                two_write_single: false,
                slice_cap: 160,
                use_goose_transport: true,
            },
            true,
        ),
    ];
    for &(label, chunk_bytes, batch_size, total_chunks, srv_mode, cli_nodelay) in cases_a {
        let srv = spawn_server(chunk_bytes, srv_mode);
        let st = run_client_once(&srv.addr, total_chunks, batch_size, 1, cli_nodelay);
        println!(
            "{:<46} {:>6} {:>9.3} {:>9.3} {:>9.3} {:>8}",
            label,
            st.rpcs,
            st.p50_us / 1000.0,
            st.p99_us / 1000.0,
            st.max_us / 1000.0,
            st.stalls_ge_30ms
        );
    }

    println!(
        "\n=== Matrix B: Active Pull Throughput & Latency Sweep (GooseDB Fixed Transport) ==="
    );
    println!(
        "{:<10} {:>8} {:>5} {:>4} {:>6} {:>9} {:>9} {:>9} {:>10}",
        "Volume", "Chunk", "Batch", "Conc", "RPCs", "Wall(ms)", "p50(ms)", "p99(ms)", "MiB/s"
    );
    let fixed_mode = ServerWriteMode {
        nodelay: true,
        two_write_single: false,
        slice_cap: 160,
        use_goose_transport: true,
    };
    for &(vol_label, total_bytes) in &[("16 MiB", 16usize << 20), ("128 MiB", 128usize << 20)] {
        for &chunk_bytes in &[4usize << 10, 32 << 10, 256 << 10, 1 << 20] {
            let srv = spawn_server(chunk_bytes, fixed_mode);
            let total_chunks = total_bytes / chunk_bytes;
            for &batch_size in &[1usize, 4, 16, 64] {
                if batch_size * chunk_bytes > (4 << 20) || batch_size > total_chunks {
                    continue;
                }
                for &conc in &[1usize, 2, 4] {
                    let st = run_client_once(&srv.addr, total_chunks, batch_size, conc, true);
                    let mib_s =
                        (st.total_bytes as f64 / (1024.0 * 1024.0)) / st.elapsed.as_secs_f64();
                    println!(
                        "{:<10} {:>6}KB {:>5} {:>4} {:>6} {:>9.2} {:>9.3} {:>9.3} {:>10.1}",
                        vol_label,
                        chunk_bytes / 1024,
                        batch_size,
                        conc,
                        st.rpcs,
                        st.elapsed.as_secs_f64() * 1000.0,
                        st.p50_us / 1000.0,
                        st.p99_us / 1000.0,
                        mib_s
                    );
                }
            }
        }
    }
}

fn parse_arg(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("server") => {
            let listen = parse_arg(&args, "--listen").unwrap_or_else(|| "127.0.0.1:0".into());
            let chunk_bytes: usize = parse_arg(&args, "--chunk-bytes")
                .and_then(|s| s.parse().ok())
                .unwrap_or(256);
            let slice_cap: usize = parse_arg(&args, "--slice-cap")
                .and_then(|s| s.parse().ok())
                .unwrap_or(160);
            let mode = ServerWriteMode {
                nodelay: !args.iter().any(|a| a == "--no-nodelay"),
                two_write_single: args.iter().any(|a| a == "--two-write"),
                slice_cap,
                use_goose_transport: args.iter().any(|a| a == "--goose-transport"),
            };
            run_server(&listen, chunk_bytes, mode);
        }
        Some("client") => {
            let peer = parse_arg(&args, "--peer").expect("--peer HOST:PORT required");
            let total_chunks: usize = parse_arg(&args, "--chunks")
                .and_then(|s| s.parse().ok())
                .unwrap_or(64);
            let batch_size: usize = parse_arg(&args, "--batch-size")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let concurrency: usize = parse_arg(&args, "--concurrency")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            let nodelay = !args.iter().any(|a| a == "--no-nodelay");
            let st = run_client_once(&peer, total_chunks, batch_size, concurrency, nodelay);
            let mib_s = (st.total_bytes as f64 / (1024.0 * 1024.0)) / st.elapsed.as_secs_f64();
            println!(
                "rpcs={} bytes={} wall_ms={:.2} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} max_ms={:.3} stalls_ge_30ms={} mib_s={:.1}",
                st.rpcs,
                st.total_bytes,
                st.elapsed.as_secs_f64() * 1000.0,
                st.p50_us / 1000.0,
                st.p95_us / 1000.0,
                st.p99_us / 1000.0,
                st.max_us / 1000.0,
                st.stalls_ge_30ms,
                mib_s
            );
        }
        _ => run_suite(),
    }
}
