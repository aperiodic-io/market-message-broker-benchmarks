//! Replays `trades.pb` (length-delimited `TradeRecord`s, data/convert.py) into a Precog stream as
//! one writer, as a collector does: each trade's dedup id is `<symbol>:<id>`, its time the receive
//! time (field 6). Waits for every batch to be acknowledged (durable on the cluster's copies).
//!
//!     precog-replay <trades.pb> <stream> <writer> <token> <tcp://node>...
//!
//! `RATE` (trades/s) paces it; unset sends as fast as acks allow. With `RATE`, each trade's
//! receive time is rewritten to the wall clock (the live case), keeping the payload's other fields.
//! `KEEP_TS=1` paces without rewriting the receive times (a replay in lockstep with another).
//! `LIMIT` sends only the first so many trades. `LATE_US` delays each trade's receive time by a
//! seeded 0..=LATE_US us: a second, redundant collector's copy of the same trades.
use anyhow::{Context, Result, bail};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn varint(b: &[u8], i: &mut usize) -> Result<u64> {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let byte = *b.get(*i).context("truncated varint")?;
        *i += 1;
        v |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(v);
        }
        shift += 7;
    }
}

/// The symbol, the trade id and where field 6 (local_timestamp) is, of one TradeRecord.
fn fields(m: &[u8]) -> Result<(&[u8], &[u8], std::ops::Range<usize>)> {
    let (mut i, mut symbol, mut id, mut local) = (0, &m[..0], &m[..0], 0..0);
    while i < m.len() {
        let key = varint(m, &mut i)?;
        match key & 7 {
            0 => {
                let start = i;
                varint(m, &mut i)?;
                if key >> 3 == 6 {
                    local = start..i;
                }
            }
            1 => i += 8,
            2 => {
                let len = varint(m, &mut i)? as usize;
                match key >> 3 {
                    2 => id = &m[i..i + len],
                    4 => symbol = &m[i..i + len],
                    _ => {}
                }
                i += len;
            }
            t => bail!("wire type {t}"),
        }
    }
    Ok((symbol, id, local))
}

fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 6 {
        bail!("usage: precog-replay <trades.pb> <stream> <writer> <token> <tcp://node>...");
    }
    let rate: Option<f64> = std::env::var("RATE").ok().map(|r| r.parse()).transpose()?;
    let limit: u64 = std::env::var("LIMIT").ok().map(|r| r.parse()).transpose()?.unwrap_or(u64::MAX);
    let keep_ts = std::env::var("KEEP_TS").is_ok_and(|v| v == "1");
    let late: u64 = std::env::var("LATE_US").ok().map(|r| r.parse()).transpose()?.unwrap_or(0);
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut jitter = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        if late == 0 { 0 } else { seed % (late + 1) }
    };
    let buf = std::fs::read(&a[1])?;
    let client = precog_client::Client::connect(&a[5..], &a[4])?;
    let mut p = client.producer(&a[2], &a[3]);
    let (t0, mut i, mut n) = (Instant::now(), 0, 0u64);
    let mut dedup = Vec::with_capacity(64);
    let mut live = Vec::with_capacity(256);
    const LINGER: Duration = Duration::from_millis(5);
    let mut last_flush = Instant::now();
    while i < buf.len() && n < limit {
        let len = varint(&buf, &mut i)? as usize;
        let m = &buf[i..i + len];
        i += len;
        let (symbol, id, local) = fields(m)?;
        dedup.clear();
        dedup.extend_from_slice(symbol);
        dedup.push(b':');
        dedup.extend_from_slice(id);
        if let Some(r) = rate {
            let due = t0 + Duration::from_secs_f64(n as f64 / r);
            if let Some(wait) = due.checked_duration_since(Instant::now()) {
                // batch as the Kafka producer does (linger.ms=5): one flush per 5 ms at most
                if last_flush.elapsed() >= LINGER {
                    p.flush().await?;
                    last_flush = Instant::now();
                }
                tokio::time::sleep(wait).await;
            }
            let t = if keep_ts {
                let mut j = local.start;
                varint(m, &mut j)?
            } else {
                now_us()
            } + jitter();
            live.clear();
            live.extend_from_slice(&m[..local.start]);
            put_varint(&mut live, t);
            live.extend_from_slice(&m[local.end..]);
            p.send(t, &dedup, &live);
        } else if late > 0 {
            let mut j = local.start;
            let t = varint(m, &mut j)? + jitter();
            live.clear();
            live.extend_from_slice(&m[..local.start]);
            put_varint(&mut live, t);
            live.extend_from_slice(&m[local.end..]);
            p.send(t, &dedup, &live);
        } else {
            let mut j = local.start;
            p.send(varint(m, &mut j)?, &dedup, m);
        }
        n += 1;
        if p.is_full() {
            p.flush().await?;
        }
    }
    p.sync().await?;
    let s = t0.elapsed().as_secs_f64();
    eprintln!("{n} trades in {s:.2}s: {:.0}/s", n as f64 / s);
    println!("{n}");
    Ok(())
}
