//! K2b-7e-2b-3e-3a of ADR-0047 (decision 22): a killed journal's memory evidence
//! read back — every prefix of the golden journal, as a kill leaves it,
//! yields exactly the samples whole in it; a later version's samples, their
//! fields only added, read as they are, which the strict reader refuses; the
//! staleness a lower bound; a line no reader can read where it is.

use std::io::Cursor;

use ascetic_ddd_command_log::frame::{self, FrameError};
use ascetic_ddd_scheduler::journal::memory::{Admitted, Ended, trace};
use ascetic_ddd_scheduler::journal::{Line, Reader, Sample};
use serde_json::Value;

const GOLDEN: &[u8] = include_bytes!("../golden/journal.jsonl");

/// The golden's lines, each its bytes and what the strict reader reads.
fn lines() -> Vec<(Vec<u8>, Option<Line>)> {
    let read: Vec<Line> = Reader::new(Cursor::new(GOLDEN))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let bytes: Vec<Vec<u8>> = GOLDEN
        .split_inclusive(|b| *b == b'\n')
        .map(<[u8]>::to_vec)
        .collect();
    assert_eq!(
        bytes.len(),
        read.len() + 2,
        "a header, the lines, a trailer"
    );
    bytes
        .into_iter()
        .enumerate()
        .map(|(i, b)| (b, i.checked_sub(1).and_then(|i| read.get(i).cloned())))
        .collect()
}

fn instant(l: &Line) -> u64 {
    let v: Value = serde_json::to_value(l).unwrap();
    let (_, body) = v.as_object().unwrap().iter().next().unwrap();
    body["at"].as_str().unwrap().parse().unwrap()
}

/// Every prefix of the golden, as a kill at any byte leaves it: within the
/// header, refused; else its samples exactly those whole in it, its latest
/// instant the whole machine lines', ended open at a line's end, cut inside
/// one, at the trailer once whole.
#[test]
fn every_prefix_yields_exactly_its_whole_samples() {
    let lines = lines();
    let header = Reader::new(Cursor::new(GOLDEN)).unwrap().header().clone();
    assert!(header.admission.is_some());
    let mut ends = Vec::new();
    let mut at = 0;
    for (b, _) in &lines {
        at += b.len();
        ends.push(at);
    }
    let samples_in = |whole: usize| -> Vec<Sample> {
        lines[..whole]
            .iter()
            .filter_map(|(_, l)| match l {
                Some(Line::Sample(s)) => Some((**s).clone()),
                _ => None,
            })
            .collect()
    };
    let latest = |whole: usize| -> Option<u64> {
        lines[..whole]
            .iter()
            .filter_map(|(_, l)| l.as_ref())
            .filter(|l| !matches!(l, Line::Sample(_)))
            .map(instant)
            .max()
    };
    let mut reached = [0usize; 3];
    for cut in 0..=GOLDEN.len() {
        let got = trace(Cursor::new(&GOLDEN[..cut]));
        let whole = ends.iter().filter(|e| **e <= cut).count();
        if whole == 0 {
            assert!(matches!(got, Err(FrameError::Truncated)), "{cut}");
            continue;
        }
        let t = got.unwrap();
        assert_eq!(t.journal, header.journal);
        assert_eq!(t.t0, header.t0);
        assert_eq!(
            t.admission,
            Admitted::Read(Box::new(header.admission.clone().unwrap()))
        );
        assert_eq!(t.samples, samples_in(whole), "{cut}");
        let ended = if whole == lines.len() {
            reached[0] += 1;
            Ended::Trailer
        } else if ends.contains(&cut) {
            reached[1] += 1;
            Ended::Open
        } else {
            reached[2] += 1;
            Ended::Cut {
                line: u64::try_from(whole + 1).unwrap(),
            }
        };
        assert_eq!(t.ended, ended, "{cut}");
        let machine = if whole == lines.len() {
            whole - 1
        } else {
            whole
        };
        assert_eq!(t.last_at, latest(machine), "{cut}");
    }
    assert!(reached.iter().all(|n| *n > 0), "{reached:?}");
    assert!(
        samples_in(lines.len()).len() >= 4,
        "the golden's samples a trace is checked over"
    );
}

/// `line` with `f` applied to its kind's body.
fn edited(line: &[u8], f: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut v: Value = serde_json::from_slice(line).unwrap();
    let (_, body) = v.as_object_mut().unwrap().iter_mut().next().unwrap();
    f(body);
    let mut out = serde_json::to_vec(&v).unwrap();
    out.push(b'\n');
    out
}

/// A later version's journal: its header and its samples with fields
/// added, at their top and in every group — the trace reads the samples as
/// they are; the strict reader refuses the version, and refuses such a
/// sample at this one by its bytes. An added kind of `why` is unreadable
/// where it is, the samples before it read.
#[test]
fn a_later_version_s_samples_read_while_their_fields_are_only_added() {
    let lines = lines();
    let later = |why: Option<&str>| -> Vec<u8> {
        let mut out = Vec::new();
        for (i, (b, l)) in lines.iter().enumerate() {
            let b = match l {
                _ if i == 0 => edited(b, |h| {
                    h["journal"] = Value::from(12);
                    h["added"] = Value::from("1");
                }),
                Some(Line::Sample(_)) => edited(b, |s| {
                    s["added"] = Value::from("1");
                    for group in ["process", "cgroup", "host"] {
                        if let Some(read) = s[group].get_mut("read") {
                            read["added"] = Value::from("1");
                        }
                    }
                    s["live"]["added"] = Value::from("1");
                    s["allocator"]["added"] = Value::from("1");
                    if let Some(w) = why {
                        s["why"] = Value::from(w);
                    }
                }),
                _ => b.clone(),
            };
            out.extend(b);
        }
        out
    };
    let bytes = later(None);
    let t = trace(Cursor::new(&bytes)).unwrap();
    let want: Vec<Sample> = lines
        .iter()
        .filter_map(|(_, l)| match l {
            Some(Line::Sample(s)) => Some((**s).clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        (t.journal, &t.samples, t.ended),
        (12, &want, Ended::Trailer)
    );
    assert!(matches!(t.admission, Admitted::Read(_)));
    assert!(Reader::new(Cursor::new(&bytes)).is_err());
    let added = bytes
        .split_inclusive(|b| *b == b'\n')
        .find(|l| l.starts_with(b"{\"sample\""))
        .unwrap();
    assert!(matches!(
        frame::decode::<Line>(added, 2),
        Err(FrameError::NotCanonical { .. })
    ));
    // A kind of `why` this version has not: unreadable at the first sample.
    let first = 1 + lines
        .iter()
        .position(|(_, l)| matches!(l, Some(Line::Sample(_))))
        .unwrap();
    let t = trace(Cursor::new(later(Some("periodic")))).unwrap();
    assert_eq!(
        (t.samples.len(), t.ended),
        (
            0,
            Ended::Unreadable {
                line: u64::try_from(first).unwrap()
            }
        )
    );
}

/// The staleness: the latest machine instant less the last sample's, zero
/// where the sample is the later, none without either; the last sample's
/// wall instant its run's start and its own, none past an `i64`.
#[test]
fn the_staleness_is_a_lower_bound_and_saturates() {
    let lines = lines();
    let header = &lines[0].0;
    let sample = lines
        .iter()
        .find(|(_, l)| matches!(l, Some(Line::Sample(_))))
        .unwrap()
        .0
        .clone();
    let machine = lines
        .iter()
        .find(|(_, l)| matches!(l, Some(Line::Read(_))))
        .unwrap()
        .0
        .clone();
    let at = |line: &[u8], at: u64| edited(line, |b| b["at"] = Value::from(at.to_string()));
    let start = |t0: Option<i64>| {
        edited(header, |h| {
            h["t0"] = t0.map_or(Value::Null, |t| Value::from(t.to_string()))
        })
    };
    let journal = |parts: &[Vec<u8>]| trace(Cursor::new(parts.concat())).unwrap();
    let h = start(Some(1_000));
    let t = journal(&[
        h.clone(),
        at(&sample, 100),
        at(&machine, 250),
        at(&machine, 200),
    ]);
    assert_eq!((t.staleness(), t.last_wall()), (Some(150), Some(1_100)));
    let t = journal(&[h.clone(), at(&machine, 250), at(&sample, 400)]);
    assert_eq!(t.staleness(), Some(0));
    assert_eq!(journal(&[h.clone(), at(&machine, 250)]).staleness(), None);
    assert_eq!(journal(&[h.clone(), at(&sample, 9)]).staleness(), None);
    let t = journal(&[h, at(&sample, u64::MAX)]);
    assert_eq!(t.last_wall(), None);
    let t = journal(&[start(None), at(&sample, 9)]);
    assert_eq!(t.last_wall(), None);
    let t = journal(&[start(Some(i64::MAX)), at(&sample, 9)]);
    assert_eq!(t.last_wall(), None);
}

/// A line no reader reads — not JSON, two kinds, a second header, an instant
/// not a decimal string — ends the trace there, the samples before it kept,
/// and so does a line after the trailer; an admission not this version's
/// unreadable, the samples still read.
#[test]
fn an_unreadable_line_ends_the_trace_where_it_is() {
    let lines = lines();
    let header = lines[0].0.clone();
    let sample = lines
        .iter()
        .find(|(_, l)| matches!(l, Some(Line::Sample(_))))
        .unwrap()
        .0
        .clone();
    for bad in [
        b"not a line\n".to_vec(),
        b"{\"read\":{\"at\":\"1\"},\"end\":{\"at\":\"2\"}}\n".to_vec(),
        header.clone(),
        b"{\"read\":{\"at\":1}}\n".to_vec(),
    ] {
        let t = trace(Cursor::new(
            [header.clone(), sample.clone(), bad.clone(), sample.clone()].concat(),
        ))
        .unwrap();
        assert_eq!(
            (t.samples.len(), t.ended),
            (1, Ended::Unreadable { line: 3 }),
            "{}",
            String::from_utf8_lossy(&bad)
        );
    }
    let trailer = lines.last().unwrap().0.clone();
    for after in [
        sample.clone(),
        [sample.clone(), sample.clone()].concat(),
        b"{\"read\"".to_vec(),
    ] {
        let t = trace(Cursor::new(
            [header.clone(), sample.clone(), trailer.clone(), after].concat(),
        ))
        .unwrap();
        assert_eq!(
            (t.samples.len(), t.ended),
            (1, Ended::Unreadable { line: 4 })
        );
    }
    let t = trace(Cursor::new(
        [header.clone(), sample.clone(), trailer].concat(),
    ))
    .unwrap();
    assert_eq!((t.samples.len(), t.ended), (1, Ended::Trailer));
    let other = edited(&header, |h| h["admission"]["added"] = Value::from("1"));
    let t = trace(Cursor::new([other, sample.clone()].concat())).unwrap();
    assert_eq!((t.admission, t.samples.len()), (Admitted::Unreadable, 1));
    let none = edited(&header, |h| h["admission"] = Value::Null);
    let t = trace(Cursor::new([none, sample].concat())).unwrap();
    assert_eq!(t.admission, Admitted::Absent);
}
