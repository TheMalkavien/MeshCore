#!/usr/bin/env python3
"""Verify that the nRF52 OTA applier is genuinely self-contained in RAM.

The applier erases and rewrites the app region of flash while running. Anything
it reaches that still lives in flash - a called function, a jump veneer, a
lookup table, a string literal - reads back as 0xFF halfway through, and the
node lands in DFU with a half-written image. The compiler warns about none of
this: it will quietly move a never-written static array into .rodata (it did,
the first time this was built), and the linker will quietly route an
out-of-range call through a veneer placed in .text.

So the property is checked on the build output rather than assumed from the
source. Three passes, cheapest and most precise first:

  1. relocations: every reference made by code in .data.ramfunc must resolve to
     RAM, or to one of the staging-area symbols (flash the applier never erases)
  2. branches: no branch inside applier code may leave RAM
  3. placement: every applier symbol sits at a RAM address

A check that finds nothing to check FAILS. "0 relocations, ok" is what a moved
object directory, a renamed section or a changed objdump format looks like, and
those are exactly the days this script is needed.

Two ways to run it:

  - by hand:
        python tools/tests/check_ramfunc.py [.pio/build/<env>/firmware.elf ...]
    The toolchain is taken from ARM_TOOLCHAIN_BIN if set, else from the
    PlatformIO package directory, else from PATH.

  - as a PlatformIO post-build step (this is what makes it "fail the build"):
        extra_scripts = post:tools/tests/check_ramfunc.py
    It then hooks the link of the ELF, uses the toolchain of that very build,
    and a failure - including "could not run the check at all" - fails the
    build. The rejected ELF is kept next to where it was, renamed
    *.rejected.elf, so it can be inspected but cannot be flashed by mistake or
    taken for up to date by the next build.
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

# PlatformIO loads extra_scripts through SCons, which injects Import() into the
# script's namespace (and does not define __file__).
try:
    Import("env")  # noqa: F821 - SCons builtin
    UNDER_SCONS = True
except NameError:
    UNDER_SCONS = False

if UNDER_SCONS:
    ROOT = Path(env.subst("$PROJECT_DIR"))  # noqa: F821
else:
    ROOT = Path(__file__).resolve().parents[2]

TOOLCHAIN_PACKAGE = "toolchain-gccarmnoneeabi"

RAM_LO, RAM_HI = 0x20000000, 0x20040000

# Addresses in flash that the applier may legitimately reference: the staging
# area holds the image it is reading, and the record page is what it clears at
# the end. Neither is inside the region being erased.
FLASH_ALLOWED = ("__ota_stage_start", "__ota_stage_end", "__ota_record_page")

# Symbols expected to be RAM-resident.
RAMFUNC_HINTS = (
    "inf_bits", "inf_emit", "inf_decode", "inf_construct", "inf_codes",
    "inf_stored", "inf_fixed", "inf_dynamic", "inf_blocks", "inf_zero16",
    "inf_gzip_header", "ota_inflate_gzip", "ota_crc32_update",
    "inf_lens", "inf_lext", "inf_dists", "inf_dext", "inf_clen_order",
    "nvmcWait", "nvmcErasePage", "nvmcWritePage",
    "applyFlushPage", "applyPut", "applyPeek", "applyRun",
    "applyReadbackCrc", "applyPageMatches",
)

# ota_inflate_gzip_isize deliberately stays in flash: it only reads a gzip
# footer, long before the first erase. Veneers live in flash by construction -
# they exist so flash code can reach RAM code, and pass 2 proves no RAM code
# routes through one.
FLASH_OK_SUFFIXES = ("_isize", "_veneer")

BRANCH = re.compile(
    r"^\s*([0-9a-f]+):\s+[0-9a-f ]+\s+(bl|blx|b|b\.n|b\.w|bl\.w)(?:\.\w)?\s+([0-9a-f]+)")
LABEL = re.compile(r"^([0-9a-f]{8}) <(.+)>:")
RELOC = re.compile(r"^[0-9a-f]{8}\s+(R_ARM_\w+)\s+(\S+)")


class CheckError(Exception):
    """The check could not be carried out (as opposed to: it found a problem)."""


class Tools:
    """arm-none-eabi-nm / -objdump, located once."""

    def __init__(self, bin_dirs):
        self.searched = [str(d) for d in bin_dirs if d]
        self.nm = self._find("arm-none-eabi-nm", bin_dirs)
        self.objdump = self._find("arm-none-eabi-objdump", bin_dirs)

    def _find(self, name, bin_dirs):
        for d in bin_dirs:
            if not d:
                continue
            hit = shutil.which(name, path=str(d))
            if hit:
                return hit
        hit = shutil.which(name)          # last resort: whatever is on PATH
        if hit:
            return hit
        raise CheckError("%s not found (looked in %s, then PATH); set "
                         "ARM_TOOLCHAIN_BIN to the toolchain's bin directory"
                         % (name, ", ".join(self.searched) or "no directory"))


def default_bin_dirs():
    dirs = []
    if os.environ.get("ARM_TOOLCHAIN_BIN"):
        dirs.append(Path(os.environ["ARM_TOOLCHAIN_BIN"]))
    dirs.append(Path(os.path.expanduser("~")) / ".platformio" / "packages"
                / TOOLCHAIN_PACKAGE / "bin")
    return dirs


def run(cmd):
    try:
        return subprocess.run([str(c) for c in cmd], capture_output=True, text=True,
                              check=True).stdout
    except subprocess.CalledProcessError as e:
        raise CheckError("%s failed (exit %d): %s"
                         % (Path(str(cmd[0])).name, e.returncode,
                            (e.stderr or "").strip()[:300]))
    except OSError as e:
        raise CheckError("cannot run %s: %s" % (cmd[0], e))


def symbols(tools, elf):
    out = {}
    for line in run([tools.nm, "-S", "--defined-only", elf]).splitlines():
        parts = line.split()
        if len(parts) == 4:
            out[parts[3]] = (int(parts[0], 16), int(parts[1], 16))
        elif len(parts) == 3:
            out[parts[2]] = (int(parts[0], 16), 0)
    return out


def check_relocations(tools, build_dir, syms):
    """Pass 1: what does the RAM code actually reference?"""
    problems = []
    seen = 0
    obj_dir = build_dir / "src" / "helpers" / "nrf52"
    objs = sorted(obj_dir.glob("*.o"))
    with_ramfunc = 0
    for obj in objs:
        dump = run([tools.objdump, "-r", obj])
        in_ramfunc = False
        obj_has_ramfunc = False
        for line in dump.splitlines():
            if line.startswith("RELOCATION RECORDS FOR"):
                in_ramfunc = ".data.ramfunc" in line
                obj_has_ramfunc = obj_has_ramfunc or in_ramfunc
                continue
            if not in_ramfunc:
                continue
            m = RELOC.match(line)
            if not m:
                continue
            seen += 1
            target = m.group(2)
            if target.startswith((".data", ".bss")):
                continue                      # RAM by construction
            if target.startswith((".text", ".rodata")):
                problems.append("%s: RAM code references section %s"
                                % (obj.name, target))
                continue
            if target in FLASH_ALLOWED:
                continue
            addr = syms.get(target, (None, 0))[0]
            if addr is None:
                problems.append("%s: RAM code references unknown symbol %s"
                                % (obj.name, target))
            elif not (RAM_LO <= addr < RAM_HI):
                problems.append("%s: RAM code references %s at 0x%X (flash)"
                                % (obj.name, target, addr))
        with_ramfunc += 1 if obj_has_ramfunc else 0

    # Nothing found is a failure of the check, not a clean bill of health.
    if not objs:
        problems.append("no object files under %s - the relocation pass checked "
                        "nothing (build layout changed?)" % obj_dir)
    elif with_ramfunc == 0:
        problems.append("none of the %d objects under %s has a .data.ramfunc "
                        "relocation section - section renamed, or objdump output "
                        "not understood" % (len(objs), obj_dir))
    elif seen == 0:
        problems.append("0 relocations parsed from .data.ramfunc - objdump "
                        "output not understood")
    return problems, seen, len(objs)


def check_branches_and_placement(tools, elf, syms):
    """Passes 2 and 3."""
    problems = []
    ranges = []
    found = set()

    for name, (addr, size) in syms.items():
        if name.endswith(FLASH_OK_SUFFIXES):
            continue
        hit = next((h for h in RAMFUNC_HINTS if h in name), None)
        if hit is None:
            continue
        found.add(hit)
        if not (RAM_LO <= addr < RAM_HI):
            problems.append("%s is at 0x%X, not in RAM" % (name, addr))
        elif size:
            ranges.append((addr, addr + size, name))

    missing = [h for h in RAMFUNC_HINTS if h not in found]
    if missing:
        problems.append("symbols missing from the ELF (renamed? inlined away?): %s"
                        % ", ".join(missing))

    cur = None
    branches = 0
    for line in run([tools.objdump, "-D", "-j", ".data", elf]).splitlines():
        m = LABEL.match(line)
        if m:
            addr = int(m.group(1), 16)
            cur = m.group(2) if any(lo <= addr < hi for lo, hi, _ in ranges) else None
            continue
        if cur is None:
            continue
        m = BRANCH.match(line)
        if m:
            branches += 1
            target = int(m.group(3), 16)
            if not (RAM_LO <= target < RAM_HI):
                problems.append("%s: %s to 0x%X leaves RAM"
                                % (cur, m.group(2), target))

    if not ranges:
        problems.append("no applier symbol found in RAM - the placement pass "
                        "checked nothing")
    if branches == 0:
        # The applier is a few dozen functions calling each other: no branch at
        # all means the disassembly was not parsed, not that there is none.
        problems.append("0 branches found in the applier code - the branch pass "
                        "checked nothing (objdump output not understood?)")
    return problems, len(ranges), branches


def check_elf(tools, elf, require_ota):
    """Returns (checked, failed)."""
    name = elf.parent.name
    if not elf.is_file():
        print("%s: %s does not exist" % (name, elf))
        print("   FAIL  nothing to check")
        return False, True

    syms = symbols(tools, elf)
    if "__ota_app_start" not in syms or "__ota_app_limit" not in syms:
        if require_ota:
            print("%s: no __ota_app_start/__ota_app_limit in the ELF" % name)
            print("   FAIL  not linked with the OTA linker script, nothing to check")
            return False, True
        print("%s: not an OTA build (no __ota_app_start), skipped" % name)
        return False, False

    rel_problems, nrel, nobj = check_relocations(tools, elf.parent, syms)
    br_problems, nsym, nbranch = check_branches_and_placement(tools, elf, syms)
    problems = rel_problems + br_problems

    print("%s: app 0x%X..0x%X" % (name,
                                  syms["__ota_app_start"][0],
                                  syms["__ota_app_limit"][0]))
    print("   %d relocations from %d objects, %d symbols in RAM, %d branches"
          % (nrel, nobj, nsym, nbranch))
    for p in problems:
        print("   FAIL  %s" % p)
    if not problems:
        print("   ok    the applier touches nothing in the erased region")
    return True, bool(problems)


def check(elves, bin_dirs, require_ota):
    """Returns a process exit code: 0 only if at least one ELF was checked and
    every checked ELF is clean."""
    try:
        tools = Tools(bin_dirs)
        checked = 0
        failed = False
        for elf in elves:
            did, bad = check_elf(tools, elf, require_ota)
            checked += 1 if did else 0
            failed = failed or bad
    except CheckError as e:
        print("check_ramfunc: FAIL  cannot verify the applier: %s" % e)
        return 2

    if checked == 0 and not failed:
        print("check_ramfunc: FAIL  no OTA build was checked")
        return 1
    return 1 if failed else 0


def main():
    elves = [Path(a) for a in sys.argv[1:]]
    explicit = bool(elves)
    if not elves:
        elves = sorted((ROOT / ".pio" / "build").glob("*lora_ota*/firmware.elf"))
    if not elves:
        print("check_ramfunc: FAIL  no *lora_ota* build found under .pio/build")
        return 1
    # An ELF named on the command line is a claim that it is an OTA build.
    return check(elves, default_bin_dirs(), require_ota=explicit)


def _scons_post_link(source, target, env):  # noqa: ARG001 - SCons action signature
    elf = Path(str(target[0]))
    bin_dirs = []
    try:
        pkg = env.PioPlatform().get_package_dir(TOOLCHAIN_PACKAGE)
        if pkg:
            bin_dirs.append(Path(pkg) / "bin")
    except Exception as e:  # noqa: BLE001 - any PlatformIO API surprise
        print("check_ramfunc: toolchain package lookup failed (%s), "
              "falling back to the default locations" % e)
    bin_dirs += default_bin_dirs()

    print("check_ramfunc: verifying that the OTA applier is RAM-only (%s)" % elf.name)
    rc = check([elf], bin_dirs, require_ota=True)
    if rc != 0:
        rejected = elf.with_name(elf.stem + ".rejected" + elf.suffix)
        try:
            os.replace(str(elf), str(rejected))
            print("check_ramfunc: build FAILED - ELF kept as %s" % rejected)
        except OSError as e:
            print("check_ramfunc: build FAILED (and could not rename the ELF: %s)" % e)
    return rc      # non-zero fails the SCons action, hence the build


if UNDER_SCONS:
    env.AddPostAction("$BUILD_DIR/${PROGNAME}.elf", _scons_post_link)  # noqa: F821
elif __name__ == "__main__":
    sys.exit(main())
