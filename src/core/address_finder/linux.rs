//! Fallback for stripped Ruby 3+ builds without ruby_current_vm_ptr.

use std::collections::HashSet;
use std::fs::File;
use std::mem::size_of;
use std::ops::Range;
use std::os::unix::fs::FileExt;

use anyhow::{bail, ensure, Context, Result};
use goblin::container::Ctx;
use goblin::elf::{program_header::PT_LOAD, Elf, ProgramHeader};
use proc_maps::MapRange;
use remoteprocess::{Process, ProcessMemory};
use spytools::{binary_parser::BinaryInfo, ProcessInfo};

use super::{get_current_thread_address, RubyVersion, VmSearch};

const WORD: usize = size_of::<usize>();

// spytools can return .tbss as the first SHT_NOBITS section. Instead use
// the zero-filled tail of each writable PT_LOAD. It can span the end of a
// file-backed page and anonymous pages, including glibc's named BSS maps.
fn zero_fill(ph: &ProgramHeader, bias: u64) -> Option<Range<usize>> {
    if ph.p_type != PT_LOAD || !ph.is_write() || ph.p_filesz >= ph.p_memsz {
        return None;
    }
    let base = bias.checked_add(ph.p_vaddr)?;
    let start = usize::try_from(base.checked_add(ph.p_filesz)?).ok()?;
    let end = usize::try_from(base.checked_add(ph.p_memsz)?).ok()?;
    let start = start.checked_next_multiple_of(WORD)?;
    (start < end).then_some(start..end)
}

fn program_headers(image: &BinaryInfo) -> Result<Vec<ProgramHeader>> {
    // Use spytools' /proc/<pid> path. Only read the headers, not the symbol tables again.
    let file = File::open(&image.filename)?;
    let mut bytes = [0; goblin::elf64::header::SIZEOF_EHDR];
    file.read_exact_at(&mut bytes, 0)?;
    let header = Elf::parse_header(&bytes)?;
    let ctx = Ctx::new(header.container()?, header.endianness()?);
    let count = usize::from(header.e_phnum);
    let mut table = vec![0; count * ProgramHeader::size(ctx)];
    file.read_exact_at(&mut table, header.e_phoff)?;
    Ok(ProgramHeader::parse(&table, 0, count, ctx)?)
}

fn plausible_pointer(addr: usize, maps: &[MapRange]) -> bool {
    if addr == 0 || addr % WORD != 0 {
        return false;
    }
    // /proc/<pid>/maps is ordered by address.
    let index = maps.partition_point(|m| m.start() <= addr);
    let Some(map) = maps[..index].last() else {
        return false;
    };
    map.is_read() && map.is_write() && addr - map.start() < map.size()
}

pub(super) fn find_vm_slot(
    info: &ProcessInfo,
    process: &Process,
    ruby: &RubyVersion,
    search: &mut VmSearch,
) -> Result<(usize, usize)> {
    let image = info
        .library
        .as_ref()
        .or(info.binary.as_ref())
        .context("No Ruby image")?;
    let mut seen = HashSet::new();
    // Cap the bulk read across all load segments, even for unusually large images.
    let mut remaining = 1024 * 1024;
    for range in program_headers(image)?
        .iter()
        .filter_map(|ph| zero_fill(ph, image.offset))
    {
        let len = range.len().min(remaining);
        if len < WORD || !proc_maps::maps_contain_addr_range(range.start, len, &info.maps) {
            continue;
        }
        remaining -= len;
        let bytes = process.copy(range.start, len)?;
        for (index, chunk) in bytes.chunks_exact(WORD).enumerate() {
            let vm = usize::from_ne_bytes(chunk.try_into().unwrap());
            if !plausible_pointer(vm, &info.maps) || !seen.insert(vm) {
                continue;
            }

            // In Ruby 3+ rb_vm_struct starts with the RubyVM object and the
            // next/prev pointers of ractor.set. Reject unrelated globals with
            // one read before probing individual words for the main thread.
            ensure!(!search.exhausted(), "Ruby VM search limit reached");
            search.probes += 1;
            let Ok(prefix) = process.copy_struct::<[usize; 3]>(vm) else {
                continue;
            };
            if !prefix
                .iter()
                .all(|&addr| plausible_pointer(addr, &info.maps))
            {
                continue;
            }

            search.walks += 1;
            let slot = range.start + index * WORD;
            if let Ok(ec) = get_current_thread_address(info, process, ruby, slot) {
                return Ok((slot, ec));
            }
        }
    }
    bail!("No matching VM in the Ruby image's writable segments")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{address_finder::inspect_ruby_process, process::tests::RubyScript};
    use std::time::{Duration, Instant};

    #[test]
    fn zero_fill_spans_partial_file_page_and_anonymous_pages() {
        let mut ph = ProgramHeader {
            p_type: PT_LOAD,
            p_flags: goblin::elf::program_header::PF_W,
            p_vaddr: 0x2000,
            p_filesz: 0x123,
            p_memsz: 0x4000,
            ..Default::default()
        };
        let range = zero_fill(&ph, 0x10000).unwrap();
        assert_eq!(range, (0x12123usize.next_multiple_of(WORD)..0x16000));
        assert!(zero_fill(&ph, u64::MAX).is_none());
        ph.p_type = goblin::elf::program_header::PT_TLS;
        assert!(zero_fill(&ph, 0).is_none());
        ph.p_type = PT_LOAD;
        ph.p_flags = 0;
        assert!(zero_fill(&ph, 0).is_none());
    }

    #[test]
    fn discovers_vm_without_current_vm_symbol() {
        // Signal readiness from a known Ruby frame, independently of rbspy's
        // normal attach path (which itself needs this fallback on stripped builds).
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("version");
        let child = RubyScript::new_with_args(
            "-e",
            &[
                "def wait_for_rbspy; File.write(ARGV[0], RUBY_VERSION); sleep; end; wait_for_rbspy"
                    .into(),
                ready.to_str().unwrap().into(),
            ],
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        let version = loop {
            if let Ok(version) = std::fs::read_to_string(&ready) {
                if !version.is_empty() {
                    break semver::Version::parse(&version).unwrap();
                }
            }
            assert!(Instant::now() < deadline, "Ruby did not signal readiness");
            std::thread::sleep(Duration::from_millis(10));
        };
        if version.major < 3 {
            return;
        }

        let mut info = ProcessInfo::new::<spytools::process::RubyProcessType>(&child).unwrap();
        let expected = info.get_symbol("ruby_current_vm_ptr").copied();
        for image in info.binary.iter_mut().chain(info.library.iter_mut()) {
            image.symbols.remove("ruby_current_vm_ptr");
        }

        let mut search = VmSearch::default();
        let vm = inspect_ruby_process(&child, &info, None, &mut search).unwrap();
        if let Some(slot) = expected {
            assert_eq!(vm.ruby_vm_addr_location, slot as usize);
        }
        let trace = (vm.ruby_version.get_stack_trace_fn)(
            vm.current_thread_addr_location,
            vm.ruby_vm_addr_location,
            vm.global_symbols_addr_location,
            &child,
            child.id(),
            false,
            &mut Default::default(),
        )
        .unwrap()
        .unwrap();
        assert!(
            trace.iter().any(|f| f.name.ends_with("wait_for_rbspy")),
            "{trace}"
        );

        // Consume the last probe, then retry with the same budget. The
        // first probe might already be the VM, but a retry must stop.
        search.probes = VmSearch::MAX_PROBES - 1;
        let _ = inspect_ruby_process(&child, &info, None, &mut search);
        assert_eq!(search.probes, VmSearch::MAX_PROBES);
        assert!(inspect_ruby_process(&child, &info, None, &mut search).is_err());
        assert_eq!(search.probes, VmSearch::MAX_PROBES);

        let mut search = VmSearch {
            walks: VmSearch::MAX_WALKS,
            ..Default::default()
        };
        assert!(inspect_ruby_process(&child, &info, None, &mut search).is_err());
        assert_eq!(search.probes, 0);
        info.maps.clear();
        assert!(inspect_ruby_process(&child, &info, None, &mut VmSearch::default()).is_err());
    }
}
