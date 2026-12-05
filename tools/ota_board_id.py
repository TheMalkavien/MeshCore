# PlatformIO pre-script: gives every build its board identity, -D OTA_BOARD_ID="<id>".
#
# Firmwares that embed the LoRa OTA receiver turn it into the marker
# "MCOTA-BOARD:<id>" inside the image and into the 'board=<id>' field of their
# START reply (src/helpers/LoRaOTASession.cpp, docs/ota_protocol.md); a client
# refuses to send an image whose marker differs from what the target announces.
# Builds without the receiver compile the macro to nothing.
#
# The id names the BOARD, not the environment: moving a node from one env of a
# board to another (repeater -> repeater_lora_ota, room server, ...) is routine
# and must compare equal, while another board's image must not. In order:
#   1. custom_ota_board_id = <id> in the env or a section it extends: for boards
#      that share a variant directory but are wired differently
#   2. the variant directory of the env's '-I variants/<dir>' build flag, which
#      is where a board's pins live
#   3. the env name, when the env uses no variant directory at all
#
# Done in a script rather than with '-D OTA_BOARD_ID=\"...\"' in build_flags: the
# variant cannot be interpolated there, and the quoting of a string macro
# differs between Windows and POSIX shells. Passing the definition to SCons as a
# (name, value) pair leaves the escaping to PlatformIO on both.

import re

Import("env")

OTA_BOARD_ID_MAX = 32   # LORA_OTA_BOARD_ID_MAX in LoRaOTASession.h


def _flags_text(value):
    if isinstance(value, (list, tuple)):
        return " ".join(str(v) for v in value)
    return str(value or "")


def _board_id():
    explicit = str(env.GetProjectOption("custom_ota_board_id", "") or "").strip()
    if explicit:
        return explicit, "custom_ota_board_id"
    flags = _flags_text(env.GetProjectOption("build_flags", ""))
    variants = []
    for name in re.findall(r"-I\s*[\"']?(?:[^\s\"']*[/\\])?variants[/\\]([^\s\"'/\\]+)", flags):
        if name not in variants:
            variants.append(name)
    if len(variants) == 1:
        return variants[0], "variant directory"
    if len(variants) > 1:
        # Which of them holds the pins cannot be guessed, and a wrong guess
        # would let another board's image through.
        return None, "several variant directories: %s" % ", ".join(variants)
    return env.subst("$PIOENV"), "env name"


board_id, source = _board_id()

# The id is a bare field value in a reply whose fields are separated by commas
# and spaces, and clients match it as [A-Za-z0-9._+-]+. An id that does not fit
# is never 'fixed' (a truncated or rewritten one could collide with another
# board's): the build goes on without an identity, which the firmware and the
# clients treat as 'unknown' - no marker, no field, nothing blocked. Most envs
# do not embed the OTA receiver at all, so this must not fail their build.
if board_id and re.match(r"^[A-Za-z0-9._+-]{1,%d}$" % OTA_BOARD_ID_MAX, board_id):
    env.Append(CPPDEFINES=[("OTA_BOARD_ID", env.StringifyMacro(board_id))])
else:
    print("ota_board_id.py: WARNING, no OTA board identity for env '%s' (%s%s). "
          "Set custom_ota_board_id to 1..%d characters of A-Z a-z 0-9 . _ + -"
          % (env.subst("$PIOENV"), source, ": '%s'" % board_id if board_id else "", OTA_BOARD_ID_MAX))
