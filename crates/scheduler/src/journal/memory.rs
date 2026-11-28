//! A journal's memory evidence read back after its run — whole, cut short by
//! a kill, or of a later version (ADR-0047 decision 22, K2b-7e-2b-3e): each
//! line's kind peeked, a sample's fields decoded alone, none of the strict
//! reader's checks — a killed run's journal has no trailer to check, and a
//! later version's lines have no schema here. Evidence, not a verdict: no
//! fold reads it; its consumer is K2b-7e-2c's factor.

use std::collections::BTreeMap;
use std::io::BufRead;

use ascetic_ddd_command_log::frame::{self, FrameError};
use ascetic_ddd_command_log::wire::{i64s_option, u64s_option};
use serde::Deserialize;

use super::{Admission, Sample};

/// How a journal's bytes ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// At its trailer: its run finished it.
    Trailer,
    /// After a whole line, with no trailer: its run stopped between two
    /// lines.
    Open,
    /// Inside a line, cut short: its run stopped writing it.
    Cut {
        /// The line, counted from the header's 1.
        line: u64,
    },
    /// At a line this reader cannot read: not a line's bytes, a kind's
    /// fields not only added to, a second header, a line after the trailer.
    Unreadable {
        /// The line, counted from the header's 1.
        line: u64,
    },
}

/// Admission's evidence, as a journal's header carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admitted {
    /// None: a run before version 8's, or a test's.
    Absent,
    /// Read.
    Read(Box<Admission>),
    /// Carried, and not readable as this version's.
    Unreadable,
}

/// What a journal says of its run's memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trace {
    /// Its version, as its header states it.
    pub journal: u32,
    /// Its run's clock's start, microseconds since the epoch.
    pub t0: Option<i64>,
    /// Admission's evidence.
    pub admission: Admitted,
    /// Its samples, in order: each one whole.
    pub samples: Vec<Sample>,
    /// The latest instant a machine line read carries: a line is made at
    /// its step's instant or later and written after, so the journal's last
    /// write was no earlier — a lower bound.
    pub last_at: Option<u64>,
    /// How its bytes ended.
    pub ended: Ended,
}

impl Trace {
    /// How long after its last sample the journal's run still wrote, at
    /// least: the latest machine line's instant less the last sample's, none
    /// for none of either, zero where the sample is the later.
    pub fn staleness(&self) -> Option<u64> {
        Some(self.last_at?.saturating_sub(self.samples.last()?.at))
    }

    /// Its last sample's wall instant, microseconds since the epoch: its
    /// run's start and its own instant; none for none, or past an `i64`.
    pub fn last_wall(&self) -> Option<i64> {
        let at = i64::try_from(self.samples.last()?.at).ok()?;
        self.t0?.checked_add(at)
    }
}

/// The header's fields a trace takes, any other ignored.
#[derive(Deserialize)]
struct Head {
    header: HeadFields,
}

#[derive(Deserialize)]
struct HeadFields {
    journal: u32,
    #[serde(default, with = "i64s_option")]
    t0: Option<i64>,
}

/// The header's admission alone, peeked apart: unreadable, the rest still
/// read.
#[derive(Deserialize)]
struct Admits {
    header: AdmitsFields,
}

#[derive(Deserialize)]
struct AdmitsFields {
    #[serde(default)]
    admission: Option<Admission>,
}

/// A line's instant, its kind's name aside, any other field ignored.
#[derive(Deserialize)]
struct At {
    #[serde(default, with = "u64s_option")]
    at: Option<u64>,
}

/// A sample's line.
#[derive(Deserialize)]
struct Sampled {
    sample: Sample,
}

/// Reads `input`'s memory evidence: its header's version, start and
/// admission, each sample whole, the latest machine instant and how it
/// ended. Refused only where the first line is no header — or where `input`
/// fails to read.
pub fn trace(mut input: impl BufRead) -> Result<Trace, FrameError> {
    let bytes = frame::next_line(&mut input)?.ok_or(FrameError::Truncated)?;
    let Head {
        header: HeadFields { journal, t0 },
    } = frame::peek(&bytes, 1)?;
    let admission = match frame::peek::<Admits>(&bytes, 1) {
        Ok(Admits {
            header: AdmitsFields { admission: None },
        }) => Admitted::Absent,
        Ok(Admits {
            header: AdmitsFields { admission: Some(a) },
        }) => Admitted::Read(Box::new(a)),
        Err(_) => Admitted::Unreadable,
    };
    let mut out = Trace {
        journal,
        t0,
        admission,
        samples: Vec::new(),
        last_at: None,
        ended: Ended::Open,
    };
    let mut line = 1u64;
    loop {
        line = line.saturating_add(1);
        let bytes = match frame::next_line(&mut input) {
            Ok(Some(b)) => b,
            Ok(None) => return Ok(out),
            Err(FrameError::Truncated) => {
                out.ended = Ended::Cut { line };
                return Ok(out);
            }
            Err(e) => return Err(e),
        };
        let Ok(kinds) = frame::peek::<BTreeMap<String, At>>(&bytes, line) else {
            out.ended = Ended::Unreadable { line };
            return Ok(out);
        };
        let mut kind = kinds.into_iter();
        let (Some((name, At { at })), None) = (kind.next(), kind.next()) else {
            out.ended = Ended::Unreadable { line };
            return Ok(out);
        };
        match name.as_str() {
            // The journal's end: a line after it is no run's.
            "trailer" => {
                out.ended = match frame::next_line(&mut input) {
                    Ok(None) => Ended::Trailer,
                    Ok(Some(_)) | Err(FrameError::Truncated) => Ended::Unreadable {
                        line: line.saturating_add(1),
                    },
                    Err(e) => return Err(e),
                };
                return Ok(out);
            }
            "header" => {
                out.ended = Ended::Unreadable { line };
                return Ok(out);
            }
            "sample" => match frame::peek::<Sampled>(&bytes, line) {
                Ok(Sampled { sample }) => out.samples.push(sample),
                Err(_) => {
                    out.ended = Ended::Unreadable { line };
                    return Ok(out);
                }
            },
            _ => {
                if let Some(at) = at {
                    out.last_at = Some(out.last_at.map_or(at, |l| l.max(at)));
                }
            }
        }
    }
}
