//! Disk storage for transactions too large to hold in memory.
//!
//! Entries are written in segments. Undo works newest first, so it only ever
//! needs the last segment back, and the file is used as a stack of segments.

use std::fs::File;
use std::io::{self, BufReader, BufWriter, Error, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::Context;

use crate::gaps::GapKind;
use crate::lri::Lri;
use crate::parser::{Rid, TableId};
use crate::tx_buffer::{Entry, Op, OwnedImage};

#[derive(Debug)]
pub struct Spill {
    file: File,
    segments: Vec<Segment>,
    end: u64,
}

#[derive(Debug)]
struct Segment {
    start: u64,
    entries: usize,
}

impl Spill {
    pub fn new(dir: &Path) -> anyhow::Result<Self> {
        // Unnamed, so the OS reclaims it however we exit.
        let file = tempfile::tempfile_in(dir)
            .with_context(|| format!("creating a spill file in {}", dir.display()))?;
        Ok(Self {
            file,
            segments: Vec::new(),
            end: 0,
        })
    }

    /// Writes `entries` as a new segment.
    pub fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(self.end))?;
        let mut out = BufWriter::new(&self.file);
        for entry in entries {
            write_entry(&mut out, entry)?;
        }
        out.flush()?;
        drop(out);
        self.segments.push(Segment {
            start: self.end,
            entries: entries.len(),
        });
        self.end = self.file.stream_position()?;
        Ok(())
    }

    /// Removes the last segment and returns its entries.
    pub fn pop(&mut self) -> io::Result<Option<Vec<Entry>>> {
        let Some(segment) = self.segments.pop() else {
            return Ok(None);
        };
        self.file.seek(SeekFrom::Start(segment.start))?;
        let mut input = BufReader::new(&self.file);
        let entries = (0..segment.entries)
            .map(|_| read_entry(&mut input))
            .collect::<io::Result<_>>()?;
        self.end = segment.start;
        Ok(Some(entries))
    }

    /// Streams every entry, oldest first.
    pub fn into_entries(mut self) -> impl Iterator<Item = io::Result<Entry>> {
        let total: usize = self.segments.iter().map(|s| s.entries).sum();
        let mut failed = self.file.rewind().err();
        let mut input = BufReader::new(self.file);
        (0..total).map(move |_| match failed.take() {
            Some(e) => Err(e),
            None => read_entry(&mut input),
        })
    }
}

fn write_entry(out: &mut impl Write, entry: &Entry) -> io::Result<()> {
    out.write_all(&entry.lri.part1.to_le_bytes())?;
    out.write_all(&entry.lri.part2.to_le_bytes())?;
    out.write_all(&entry.lso.to_le_bytes())?;
    out.write_all(&entry.table.tablespace.to_le_bytes())?;
    out.write_all(&entry.table.object.to_le_bytes())?;
    match &entry.op {
        Op::Insert { rid, new } => {
            out.write_all(&[0])?;
            out.write_all(&rid.0)?;
            write_image(out, new)
        }
        Op::Delete { rid, old } => {
            out.write_all(&[1])?;
            out.write_all(&rid.0)?;
            write_image(out, old)
        }
        Op::Update { rid, old, new } => {
            out.write_all(&[2])?;
            out.write_all(&rid.0)?;
            write_image(out, old)?;
            write_image(out, new)
        }
        Op::Truncate => out.write_all(&[3]),
        Op::TableAltered => out.write_all(&[4]),
        Op::Gap(kind) => out.write_all(&[
            5,
            match kind {
                GapKind::Load => 0,
                GapKind::NotLogged => 1,
                GapKind::CaptureDisabled => 2,
                GapKind::Dictionary => 3,
                GapKind::UnknownRecord => 4,
                GapKind::UnmatchedUndo => 5,
            },
        ]),
    }
}

fn write_image(out: &mut impl Write, image: &OwnedImage) -> io::Result<()> {
    let mut sized = |tag: u8, bytes: &[u8]| {
        let len = u32::try_from(bytes.len()).map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
        out.write_all(&[tag])?;
        out.write_all(&len.to_le_bytes())?;
        out.write_all(bytes)
    };
    match image {
        OwnedImage::User(bytes) => sized(0, bytes),
        OwnedImage::Overflow(bytes) => sized(1, bytes),
        OwnedImage::Pointer(rid) => {
            out.write_all(&[2])?;
            out.write_all(&rid.0)
        }
        OwnedImage::Internal => out.write_all(&[3]),
        OwnedImage::Unknown { kind, format } => out.write_all(&[4, *kind, *format]),
    }
}

fn array<const N: usize>(input: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn bad_tag(tag: u8) -> Error {
    Error::new(ErrorKind::InvalidData, format!("unexpected tag {tag}"))
}

fn read_entry(input: &mut impl Read) -> io::Result<Entry> {
    let lri = Lri::new(
        u64::from_le_bytes(array(input)?),
        u64::from_le_bytes(array(input)?),
    );
    let lso = u64::from_le_bytes(array(input)?);
    let table = TableId {
        tablespace: u16::from_le_bytes(array(input)?),
        object: u16::from_le_bytes(array(input)?),
    };
    let [tag] = array(input)?;
    let op = match tag {
        0 => Op::Insert {
            rid: Rid(array(input)?),
            new: read_image(input)?,
        },
        1 => Op::Delete {
            rid: Rid(array(input)?),
            old: read_image(input)?,
        },
        2 => Op::Update {
            rid: Rid(array(input)?),
            old: read_image(input)?,
            new: read_image(input)?,
        },
        3 => Op::Truncate,
        4 => Op::TableAltered,
        5 => {
            let [kind] = array(input)?;
            Op::Gap(match kind {
                0 => GapKind::Load,
                1 => GapKind::NotLogged,
                2 => GapKind::CaptureDisabled,
                3 => GapKind::Dictionary,
                4 => GapKind::UnknownRecord,
                5 => GapKind::UnmatchedUndo,
                other => return Err(bad_tag(other)),
            })
        }
        other => return Err(bad_tag(other)),
    };
    Ok(Entry {
        lri,
        lso,
        table,
        op,
    })
}

fn read_image(input: &mut impl Read) -> io::Result<OwnedImage> {
    let sized = |input: &mut _| {
        let mut bytes =
            vec![0; usize::try_from(u32::from_le_bytes(array(input)?)).map_err(Error::other)?];
        Read::read_exact(input, &mut bytes)?;
        io::Result::Ok(bytes)
    };
    let [tag] = array(input)?;
    Ok(match tag {
        0 => OwnedImage::User(sized(input)?),
        1 => OwnedImage::Overflow(sized(input)?),
        2 => OwnedImage::Pointer(Rid(array(input)?)),
        3 => OwnedImage::Internal,
        4 => {
            let [kind, format] = array(input)?;
            OwnedImage::Unknown { kind, format }
        }
        other => return Err(bad_tag(other)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_of_entry_round_trips() {
        let rid = Rid([1, 2, 3, 4, 5, 6]);
        let ops = [
            Op::Insert {
                rid,
                new: OwnedImage::User(vec![1; 300]),
            },
            Op::Delete {
                rid,
                old: OwnedImage::Overflow(vec![]),
            },
            Op::Update {
                rid,
                old: OwnedImage::Pointer(rid),
                new: OwnedImage::Internal,
            },
            Op::Insert {
                rid,
                new: OwnedImage::Unknown { kind: 7, format: 8 },
            },
            Op::Truncate,
            Op::TableAltered,
            Op::Gap(GapKind::Load),
            Op::Gap(GapKind::NotLogged),
            Op::Gap(GapKind::CaptureDisabled),
            Op::Gap(GapKind::Dictionary),
            Op::Gap(GapKind::UnknownRecord),
            Op::Gap(GapKind::UnmatchedUndo),
        ];
        let table = TableId {
            tablespace: 2,
            object: 900,
        };
        let entries: Vec<_> = ops
            .into_iter()
            .map(|op| Entry {
                lri: Lri::new(1, u64::MAX),
                lso: u64::MAX,
                table,
                op,
            })
            .collect();

        let mut spill = Spill::new(&std::env::temp_dir()).unwrap();
        spill.append(&entries[..2]).unwrap();
        spill.append(&entries[2..]).unwrap();
        assert_eq!(spill.pop().unwrap().unwrap(), entries[2..]);
        spill.append(&entries[3..]).unwrap();
        let all: Vec<_> = spill.into_entries().map(Result::unwrap).collect();
        assert_eq!(all, [&entries[..2], &entries[3..]].concat());
    }

    #[test]
    fn an_unknown_gap_in_the_file_is_an_error() {
        let entry = Entry {
            lri: Lri::new(1, 2),
            lso: u64::MAX,
            table: TableId {
                tablespace: 2,
                object: 4,
            },
            op: Op::Gap(GapKind::Load),
        };
        let mut spill = Spill::new(&std::env::temp_dir()).unwrap();
        spill.append(&[entry]).unwrap();
        // The gap's kind is the last byte: LRI (16), LSO (8), table (4), tag (1),
        // kind.
        spill.file.seek(SeekFrom::Start(29)).unwrap();
        spill.file.write_all(&[9]).unwrap();
        let error = spill.pop().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}
