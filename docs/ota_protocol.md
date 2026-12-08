# LoRa OTA Protocol

This document describes the firmware-update protocol a repeater speaks over the mesh
("LoRa OTA"), as implemented by the repeater firmware (`examples/simple_repeater`) and
`src/helpers/LoRaOTASession.cpp`. That class holds everything described here and is
the same on every platform; the per-platform controllers derived from it
(`src/helpers/RP2040OTA.cpp`, `src/helpers/ESP32OTA.cpp`,
`src/helpers/nrf52/NRF52OTA.cpp`) only decide where the bytes go and how the image is
validated. Where a reply or a behaviour is specific to a platform, it is said so.

A client (typically a web tool driving a companion radio) logs in to the target as
**admin**, optionally moves both ends to a faster temporary radio preset, opens a
session, streams the image in chunks, closes the session and finally reboots the
target. The same commands also work on the target's serial console.

## Availability

| Platform | Condition |
|----------|-----------|
| RP2040   | Variants whose board class embeds the OTA controller |
| ESP32    | Built with `-D MESH_LORA_OTA` (otherwise `start ota` starts the WiFi/ElegantOTA portal) |
| nRF52840 | Built with `-D MESH_LORA_OTA` and the `nrf52840_s140_v6_lora_ota.ld` linker script |

A board without support answers `Err - OTA unsupported` to `ota ...` and to the
binary request, instead of staying silent.

## Transports

Both transports drive the same state machine and return the same reply strings. A
session may mix them (the reference tool opens the session in text and transfers in
binary).

### Text transport (CLI)

Commands are ordinary CLI commands, sent as `TXT_MSG` datagrams by a logged-in admin
or typed on the serial console:

```
start ota
ota begin <size> <md5> [<ack_every>] [anyboard]
ota write [<offset>] <hex>
ota status
ota end
ota abort
ota help
ota dryrun          (nRF52 only)
```

As with every CLI command, an optional `<hex-token>|` prefix (2 to 8 hex characters
followed by `|`) is reflected in front of the reply so the client can match replies
to commands.

- `size`: decimal number of bytes that will be transmitted (for a gzip image: the
  size of the gzip stream, not of the decompressed image). Must be > 0.
- `md5`: exactly 32 hex characters, MD5 of the transmitted bytes. Mandatory: a BEGIN
  without it is answered `Err - MD5 required` (every published client has always sent
  it; without it nothing would check that what was staged is what was sent).
- `ack_every`: optional, 1..64, default 1. In text transport an in-order `ota write`
  is answered `OK` once every `ack_every` chunks (and always on the last chunk); the
  others get no reply.
- `anyboard`: optional, literal. Waives the target's board check for this session
  (see [Board identity](#board-identity)).
- `offset`: optional decimal byte offset. Without it the chunk is taken to start at
  the current contiguous position.
- `hex`: chunk bytes, hex encoded, at most 160 bytes once decoded (in practice the
  CLI text length limits it to far less).

A text `ota write` whose offset is not the current contiguous position is answered
`Err - offset <offset> expected <received>`, even when the chunk was stored (see
[Block window](#block-window-and-repair)). `<received>` is the resync point.

### Binary transport (request type `0x70`)

A `REQ` datagram from a logged-in admin whose request type is `0x70`:

```
REQ payload (after decryption):
  timestamp : u32 LE   sender clock, also the anti-replay counter
  req_type  : u8       0x70
  opcode    : u8
  data      : opcode specific, see below
  (zero padding added by the cipher may follow and is ignored)

RESPONSE payload:
  tag       : u32 LE   the request timestamp, reflected
  text      : ASCII reply, NOT NUL terminated, same strings as the text transport
```

| Opcode | Name   | Data | Reply |
|--------|--------|------|-------|
| 1 | START  | none | as `start ota` |
| 2 | BEGIN  | `size:u32 LE`, `ack_every:u8` (1..64; bit 7 = `anyboard`), `md5:16 raw bytes` | as `ota begin` |
| 3 | WRITE  | `offset:u32 LE`, `len:u8` (1..160), `len` chunk bytes | **never replied** |
| 4 | END    | none | as `ota end` |
| 5 | STATUS | none, or `flags:u8`, `chunk:u8` | as `ota status` |
| 6 | ABORT  | none | as `ota abort` |

Notes:

- All integers are little-endian. Because of the cipher padding the receiver cannot
  trust the datagram length: WRITE carries an explicit `len`, and BEGIN takes the MD5
  to be present when at least 21 data bytes are (otherwise `Err - MD5 required`).
- `ack_every` is validated in BEGIN but has no effect in binary transport. Bit 7 of
  its byte (`0x80`) is the binary form of `anyboard`; a firmware older than the board
  check answers it `Err - ack_every range 1..64`, and a client only sets it for a
  target that announced `board=`.
- **WRITE is never answered**, neither `OK` nor an error. The radio is half-duplex: a
  reply in the middle of a burst would make the target deaf to the chunks that follow.
  Progress and resynchronisation go through STATUS only. As a consequence a WRITE does
  not advance the target's anti-replay counter, which is what lets the chunks of one
  burst arrive in any order.
- STATUS `flags` bit 0 asks for the miss bitmap computed for chunks of `chunk` bytes
  (see `mb=` below). Targets that do not advertise `mb=1` (firmware older than the
  shared receiver, on ESP32 and nRF52) ignore the data and answer with the hole list.
- An unknown opcode is answered `Err - unknown OTA bin cmd`.
- A request shorter than two bytes is answered `Err - bad OTA req`; a non-admin sender
  gets `Err - admin required`.
- The reply is truncated to the datagram capacity if needed.

## Session life cycle

```
idle --START--> armed --BEGIN--> active --END (complete, verified)--> staged --reboot--> new firmware
                  \________________\______ABORT / error / 5 min idle______> idle
```

### START

Opens (arms) a session and allocates the staging buffer. Reply:

```
OK - OTA ready (<n>kB free, blk=<bytes>, gz=<0|1>, nack=miss, mb=1, board=<id>)      ESP32, nRF52
OK - OTA ready (<n>kB free, blk=<bytes>, nack=miss, mb=1, vtor=<hex8>, board=<id>)   RP2040
OK - OTA ready (blk=<bytes>, nack=miss, mb=1, vtor=<hex8>, board=<id>)               RP2040, free space unknown
```

| Field | Meaning |
|-------|---------|
| `<n>kB free` | Room for the image (update partition, staging area or filesystem) |
| `blk=` | Block size in bytes: the receive window, and the cadence at which the client must checkpoint with STATUS. 16384 on RP2040 and ESP32 (4096 if the staging buffer could not be allocated), one flash page on nRF52 |
| `gz=` | `1`: a gzip stream is accepted (mandatory on nRF52). `0`: send the raw image. Absent: not advertised |
| `nack=miss` | STATUS reports what is missing in the current block (selective repair) |
| `mb=1` | STATUS can return the miss bitmap (every platform; ESP32 and nRF52 firmware older than the shared receiver did not have it) |
| `vtor=` | RP2040: address of the node's vector table (hex). Lets the client refuse an image linked for another flash layout before sending it |
| `board=` | Which board this firmware was built for, 1..32 characters of `A-Z a-z 0-9 . _ + -` (see [Board identity](#board-identity)). Always the last field, given whole or not at all. Absent on firmware older than the board identity, or built without one |

START on a session that is already transferring answers `Err - OTA already running`.
Other errors: `Err - no OTA partition`, `Err - LittleFS unavailable`.

### BEGIN

Declares the size and the MD5 of the byte stream. Reply `OK - OTA begin`.
Errors include `Err - run 'start ota' first`, `Err - OTA already running`,
`Err - bad OTA size`, `Err - MD5 required`, `Err - bad MD5 value`,
`Err - ack_every range 1..64`, `Err - too many args`, `Err - image too big`, `Err - begin failed (<code>)`,
`Err - no mem for gzip` (ESP32: the inflater is allocated here, so that a node short
of memory says so before anything is sent).

**BEGIN is idempotent** as long as not a single byte of the stream has been received:
if the reply is lost and the client repeats the same BEGIN (same size, MD5,
`ack_every` and `anyboard`), `OK - OTA begin` is returned again and nothing changes. A BEGIN with
other parameters, or any BEGIN once data has arrived, is answered
`Err - OTA already running`.

Whether the stream is a gzip stream is detected from its first two bytes (`1f 8b`);
it is not declared. On a gzip stream the MD5 covers the compressed bytes as
transmitted.

### WRITE

Stores one chunk at an absolute offset of the stream. Errors (visible in text
transport only): `Err - OTA not started`, `Err - empty OTA chunk`, `Err - OTA overflow`
(chunk past the declared size), `Err - offset <o> expected <r>`, `Err - write failed (<code>)`.
On RP2040 the first bytes of the image are checked as soon as they are in, and an
image linked for another flash layout drops the session with
`Err - wrong image: vtor <hex8>, node <hex8>` (then repeated by STATUS until the next
START, since a binary WRITE has no reply to carry it).
On every platform an image that carries another board's marker drops the session
with `Err - wrong image: board <image id>, node <node id>`, reported the same way
(see [Board identity](#board-identity) for when each platform can tell).

### Block window and repair

Chunks are collected in a RAM staging buffer of `blk` bytes that covers one block of
the stream, `[base, base + blk)`. Within that block they may arrive in any order and
more than once. Flash is only written once per complete block.

- A chunk (or the part of a chunk) below `base` is already written and is silently
  skipped.
- A chunk beyond the block is dropped, unless the current block is complete: it is
  then flushed first and the window moves on.
- `<received>` is the length of the contiguous prefix: `base` plus what is contiguous
  from the start of the current block.

STATUS is the checkpoint. On an active session it first flushes the current block if
it is complete (a flash write stalls the MCU, and a client waiting for a reply is
silent, so nothing is lost), then answers:

```
OTA active <received>/<expected> nack=miss blk=<bytes>[ miss=<off>+<len>,...][ mb=<base>:<chunk>:<hex>][ mb=1][ md5=<hex32>]
```

- `miss=`: holes of the current block as `<absolute offset>+<length>`, comma
  separated, at most 8 entries (the list is cut short when it would not fit). With
  neither `miss=` nor `mb=` there is nothing to report: the block is complete, or
  nothing of it has arrived yet - `<received>` tells which.
- `mb=<base>:<chunk>:<hex>`: returned instead of `miss=` when requested. One bit per
  chunk slot of the current block, slot *i* covering `[base + i*chunk, base + (i+1)*chunk)`;
  a set bit means the slot is not completely received. Four slots per hex digit, least
  significant bit first. Unlike the hole list it is never cut short; it is left out
  altogether if it does not fit in the reply.
- trailing `mb=1` and `md5=<hex32>`: the bitmap capability of the START reply and the
  MD5 the session was opened with (BEGIN). They are for a client that resumes a session
  it did not open in this run (START answered `Err - OTA already running`): it can keep
  using the bitmap, and check that the session is for the image it is about to send.
  Both come last and are left out, `md5=` first, when the reply has no room for them
  (replies are kept under 150 characters). `mb=1` on its own is never a bitmap: a
  bitmap always has the `<base>:<chunk>:<hex>` form.

The client resends what is reported missing, asks again, and moves to the next block
once `<received>` has reached the end of the block.

Outside an active transfer STATUS answers one of:

```
OTA armed                      session open, no BEGIN yet
OTA staged, reboot now         END succeeded, waiting for the reboot
OTA idle board=<id>            no session (`board=` as in START, when the build has one)
OTA idle (last apply <result>) board=<id>   nRF52: outcome of the last apply at boot
Err - wrong image: ...         why the last session was dropped (wrong board; on
                               RP2040 also wrong flash layout), until the next START
```

A client recognises the idle answers by the word `idle`, not by the whole string.

### END

Checks that `<received>` equals the declared size, flushes the last block, verifies
the image (MD5, gzip integrity; on nRF52 a full decompression dry run that takes
several seconds) and stages it. Reply:

```
OK - OTA staged, reboot now
```

**END is idempotent**: if the reply is lost and the client repeats END while the
image is staged, the same reply is returned. Errors include
`Err - size mismatch (<received>/<expected>)`, `Err - MD5 mismatch`,
`Err - gzip stream truncated`, `Err - gzip size mismatch`, `Err - end failed (<code>)`,
`Err - OTA not started`, `Err - wrong image: board <image id>, node <node id>` (nRF52,
where the board marker is only readable once the image is decompressed by the dry run). An END that fails verification drops the session: a new START
is needed.

END does **not** reboot.

### Reboot

The staged image is applied at the next boot. The client sends the ordinary CLI
command `reboot` (text transport); it has no reply. For 60 seconds after a
successful END the target keeps power management inhibited so that it does not miss
that command.

### ABORT

Drops the session and whatever was received. Reply `OK - OTA aborted`. Nothing is
staged; the running firmware is untouched.

## Timeouts

| What | Value | Effect |
|------|-------|--------|
| Session idle | 5 min without any OTA command | Session discarded and its buffers freed, by the node itself (no command needed) |
| Reboot grace | 60 s after a successful END | Target stays awake, session still reported as staged |
| OTA temporary preset idle | 2 min without OTA traffic | Radio returns to its configured parameters |
| `tempradio` timeout | as requested, clamped to 1440 min | Radio returns to its configured parameters |

## Session ownership

The session belongs to the admin that opened it (START / `start ota`), identified by
its public key, so it survives a new login of the same client. Until the session ends
or expires, every OTA command of **another** admin is answered

```
Err - OTA busy
```

except STATUS, which stays readable, and binary WRITE, which is dropped silently like
any WRITE. A session opened from the serial console has no owner and is not guarded.

## Temporary radio preset

A transfer is much faster on a short-range preset. The client sends, before the
session:

```
tempradio <freq>,<bw>,<sf>,<cr>,<timeout_mins>[,ota]
```

The target replies `OK - temp params for <n> mins`, switches 2 seconds later, and
returns to its configured parameters when the timeout expires.

- With the optional sixth field `ota`, the preset is also dropped once no OTA
  traffic has been received for 2 minutes (nothing ever came, or the client finished
  or vanished), instead of leaving the node unreachable for the whole timeout.
- While a session receives OTA traffic on a temporary preset, the revert deadline is
  pushed back so that it is never earlier than 2 minutes after the last OTA packet.
  A long transfer is therefore not cut by the timeout it was started with.

## Behaviour of the target during a session

- OTA replies use a short turnaround (40 ms instead of 300/600 ms, immediate ACK). On a
  flood reply this only applies on a temporary preset.
- Adverts are postponed and the periodic AGC reset is suspended.
- On a temporary preset only, channel access is aggressive: a busy channel is
  rechecked every 20 ms and the transmit is forced after 400 ms. On the configured
  preset the standard mesh channel access applies.

## Anti-replay

Logins, CLI commands and requests carry the sender's timestamp, and the target
refuses anything not newer than the last one accepted from that client. Those
counters live in RAM, and every update ends in a reboot: a recorded update session
could otherwise be played back afterwards to put an older image in.

When a session is opened (START / `start ota` answered `OK`), the target therefore
stores the timestamp of that command for the session owner in a small file
(`/s_replay`, one record per admin, replaced in place and never lowered) and reloads
it at boot. After a reboot the recorded START is refused on either transport, and so
is the login that preceded it; BEGIN, WRITE and END are refused without a START.
Nothing changes on the air.

Limits:

- Packets recorded *after* the START (a lone `reboot`, a `tempradio`) can still be
  replayed after a reboot, as on firmware without this file. That is a denial of
  service, not a way to install an image.
- The stored value is the START timestamp, not the latest one seen, on purpose: a
  client hands out one timestamp per packet, so during a transfer its counter runs
  ahead of real time. A client that keeps real time is never refused. A client is
  only ignored by that target if its clock is **behind the time of its own last
  session start** - a clock set backwards, or a restart shortly after a previous
  transfer had already pushed its counter ahead before a new START. It is accepted
  again once its clock has passed the stored value.

## Board identity

An image built for another board can leave a node deaf, with nothing left to report
it. Every firmware that embeds this receiver therefore names its board twice, from
one and the same string:

- in the image: the ASCII marker `MCOTA-BOARD:<id>` followed by a NUL byte, in clear
  in the uncompressed image, exactly once;
- in the START reply (and the idle STATUS): `board=<id>`.

`<id>` identifies the **board**, not the build environment: it is the variant
directory of the environment (`variants/<id>`, where the pin definitions live),
unless the environment sets `custom_ota_board_id` (boards that share a variant
directory but are wired differently, e.g. `rp_mini_e22_v2`). All the environments of
one board - repeater, room server, with or without LoRa OTA - share it, so moving a
node from one to another is not a mismatch. The id is injected at build time as
`-D OTA_BOARD_ID="<id>"` by `tools/ota_board_id.py`; a build without the macro has
neither marker nor field. Comparison is exact and case sensitive.

Two checks, both of which only ever refuse when **both** ids are known and differ:

1. **Client, before sending anything**: `board=` of the START reply against the
   marker found in the uncompressed image file. On a mismatch the web tool blocks and
   asks for an explicit confirmation. If the target does not announce `board=`, or
   the image has no marker, it only logs it. An image without marker sent to a target
   that does announce `board=` gets a stronger warning: it is either older than the
   marker or built without the LoRa OTA receiver, after which the node could no
   longer be updated over LoRa.
2. **Target, on the uncompressed image as it comes in**: the first well-formed marker
   (prefix, 1..48 printable non-space ASCII characters, NUL) decides; if its id
   differs, the session is dropped with
   `Err - wrong image: board <image id>, node <node id>`. An image with **no** marker
   is accepted, so that going back to a firmware older than the marker stays
   possible. A marker that straddles two blocks is found.

   | Platform | Raw image | gzip image |
   |----------|-----------|------------|
   | ESP32 | checked block by block, before the block is written | checked on the output of the inflater, before it is written |
   | nRF52 | n/a (gzip is mandatory) | checked at END, during the decompression dry run; nothing is armed on a mismatch |
   | RP2040 | checked block by block, before the block is written | **not checked**: the node stores the gzip stream as received and its bootloader inflates it. Only the client check protects this case |

   In binary transport the refusal reaches the client through the STATUS that follows
   (or as the END reply on nRF52), and STATUS keeps returning it until the next START.

**Override.** An admin who really means to flash an image carrying another id (a
board renamed between two firmware versions, a deliberately generic build) adds
`anyboard` to BEGIN - bit 7 of the `ack_every` byte in binary transport. The target
then skips its check for that session only. The web tool sets it when, and only
when, the user confirmed the mismatch dialog. A client that does not know the
override (older tool) cannot push a mismatching image past a target that checks.

## Compatibility rules

The protocol is extended without versioning; old and new peers must keep working
together in both directions.

- Frame layouts, opcodes and existing reply strings never change.
- No command gains a mandatory parameter. New parameters are optional and trailing
  (`tempradio ...,ota`, the STATUS data bytes). The one exception is the MD5 of BEGIN,
  optional in the first firmware and mandatory since: no published client ever left it
  out.
- New information is **appended** to replies as `key=value` fields. A client must
  ignore fields it does not know and must not depend on their order beyond what is
  documented here; it finds `<received>/<expected>` right after `OTA active`.
- A missing capability field means the capability is absent (`gz`, `mb`, `vtor`,
  `nack`). A missing `board=`, or an image without the board marker, means "unknown":
  nothing is refused on that ground, by either side.
- Success replies start with `OK`, failures with `Err`. A client must treat any reply
  starting with `Err` as a failure, including strings it does not know.
- A target ignores trailing request bytes it does not understand.
