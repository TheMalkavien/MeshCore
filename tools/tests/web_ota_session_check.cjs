// Déroulé d'une session OTA de l'outil web face à une cible simulée : ce que
// l'outil ENVOIE à l'annulation, sur une cible muette, sur une session perdue,
// et quand l'identité de carte diverge.
//
// La cible simulée parle comme les firmwares déployés (réponses START / STATUS
// / END sans aucun champ nouveau) : ces scénarios valent donc aussi test de
// rétrocompatibilité. Les attentes (sleep) sont ramenées à un tour de boucle.
//
// Usage: node tools/tests/web_ota_session_check.cjs

const assert = require("assert");
const crypto = require("crypto");
const { loadApp } = require("./web_ota_sandbox.cjs");

const OP = { START: 1, BEGIN: 2, WRITE: 3, END: 4, STATUS: 5, ABORT: 6 };
const OP_NAME = Object.fromEntries(Object.entries(OP).map(([k, v]) => [v, k]));
const TARGET_FULL = "0a0c54d3".repeat(8);
const TARGET = TARGET_FULL.slice(0, 12);
const TIMEOUT = { replyText: null, error: "timeout waiting binary reply", waitMs: 1 };

function makeFirmware(size, marker = "") {
  const fw = Buffer.alloc(size);
  for (let i = 0; i < size; i += 1) fw[i] = (i * 31 + 7) & 0xff;
  if (marker) Buffer.from(`${marker}\0`, "latin1").copy(fw, 64);
  return new Uint8Array(fw);
}

// Cible simulée + companion simulé. `hooks[op]` peut court-circuiter la réponse
// d'un opcode (ctx = { n: n-ième appel de cet opcode, sim, app }).
function makeSim(app, { startReply = "OK - OTA ready (64kB free, blk=4096, nack=miss)", hooks = {}, textHooks = {} } = {}) {
  const sim = {
    sent: [],        // suite des opérations émises : "START", "WRITE", "txt:reboot"…
    counts: {},
    session: null,   // { total, done, data }
    received: null,
  };
  const count = (name) => {
    sim.counts[name] = (sim.counts[name] || 0) + 1;
    return sim.counts[name];
  };
  sim.ops = (...names) => sim.sent.filter((s) => names.includes(s));

  const client = {
    connected: true,
    normalizeTargetPrefix: (hex) => String(hex).slice(0, 12),
    popLatestOffsetError: () => null,
    async sendOtaBinaryCmd(_full, opcode, payload = new Uint8Array(), waitReply = true) {
      const name = OP_NAME[opcode];
      sim.sent.push(name);
      const n = count(name);
      if (hooks[name]) {
        const forced = await hooks[name]({ n, sim, app, payload, waitReply });
        if (forced !== undefined) return forced;
      }
      switch (opcode) {
        case OP.START:
          if (sim.session) return { replyText: "Err - OTA already running", error: null };
          sim.session = { total: 0, done: 0, armed: true };
          return { replyText: startReply, error: null, routeFlood: false };
        case OP.BEGIN: {
          const total = Buffer.from(payload).readUInt32LE(0);
          sim.session = { total, done: 0, data: Buffer.alloc(total) };
          return { replyText: "OK - OTA begin", error: null };
        }
        case OP.WRITE: {
          const buf = Buffer.from(payload);
          const off = buf.readUInt32LE(0);
          const len = buf[4];
          if (sim.session && off === sim.session.done) {
            buf.copy(sim.session.data, off, 5, 5 + len);
            sim.session.done += len;
          }
          return { replyText: "", error: null };
        }
        case OP.STATUS:
          if (!sim.session) return { replyText: "OTA idle", error: null };
          if (sim.session.armed) return { replyText: "OTA armed", error: null };
          return { replyText: `OTA active ${sim.session.done}/${sim.session.total} nack=miss blk=4096`, error: null };
        case OP.END:
          if (!sim.session) return { replyText: "Err - OTA not started", error: null };
          sim.received = sim.session.data;
          sim.session = null;
          return { replyText: "OK - OTA staged, reboot now", error: null };
        case OP.ABORT:
          sim.session = null;
          return { replyText: "OK - OTA aborted", error: null };
        default:
          return { replyText: "Err - unknown", error: null };
      }
    },
    async sendRepeaterCmdAndWaitReply(_target, cmd) {
      sim.sent.push(`txt:${cmd.split(" ").slice(0, 2).join(" ")}`);
      const key = cmd.split(" ").slice(0, 2).join(" ");
      const n = count(`txt:${key}`);
      if (textHooks[key]) {
        const forced = await textHooks[key]({ n, sim, app, cmd });
        if (forced !== undefined) return forced;
      }
      if (cmd === "start ota") {
        sim.session = { total: 0, done: 0, armed: true };
        return { reply: startReply, error: null };
      }
      if (cmd.startsWith("ota begin ")) {
        const total = Number(cmd.split(" ")[2]);
        sim.session = { total, done: 0, data: Buffer.alloc(total) };
        return { reply: "OK - OTA begin", error: null };
      }
      if (cmd.startsWith("ota write ")) {
        const [, , offStr, hex] = cmd.split(" ");
        const bytes = Buffer.from(hex, "hex");
        if (sim.session && Number(offStr) === sim.session.done) {
          bytes.copy(sim.session.data, sim.session.done);
          sim.session.done += bytes.length;
        }
        return { reply: "OK", error: null };
      }
      if (cmd === "ota status") {
        return { reply: sim.session ? `OTA active ${sim.session.done}/${sim.session.total}` : "OTA idle", error: null };
      }
      if (cmd === "ota end") {
        sim.received = sim.session?.data || null;
        sim.session = null;
        return { reply: "OK - OTA staged, reboot now", error: null };
      }
      if (cmd === "ota abort") {
        sim.session = null;
        return { reply: "OK - OTA aborted", error: null };
      }
      return { reply: "Err - unknown", error: null };
    },
    async sendRepeaterCmdNoReply(_target, cmd) {
      sim.sent.push(`txt:${cmd.split(" ").slice(0, 2).join(" ")}`);
      if (cmd.startsWith("ota write ") && sim.session) {
        const [, , offStr, hex] = cmd.split(" ");
        const bytes = Buffer.from(hex, "hex");
        if (Number(offStr) === sim.session.done) {
          bytes.copy(sim.session.data, sim.session.done);
          sim.session.done += bytes.length;
        }
      }
      return null;
    },
  };
  sim.client = client;
  return sim;
}

function prepare(app, sim, firmware) {
  app.set("client", sim.client);
  app.run("otaCancelRequested = false");
  app.run("otaTargetCleanup.abortAttempted = false; otaTargetCleanup.abortConfirmed = false;"
    + " otaTargetCleanup.endAttempted = false; otaTargetCleanup.sessionLeftOpen = false;");
  const md5 = crypto.createHash("md5").update(firmware).digest("hex");
  return {
    targetHex: TARGET,
    targetFullKeyHex: TARGET_FULL,
    firmware,
    firmwareMd5: md5,
    firmwareVariants: { raw: { bytes: firmware, md5, format: "bin" }, gz: null },
    chunkSizeInput: 100,
    ackEveryInput: 4,
    noAckGapMs: 0,
    checkpointTimeoutMs: 50,
    statusTimeoutMs: 500,
    ackSettleGapMs: 0,
    radioProfile: null,
  };
}

async function expectReject(promise, pattern) {
  try {
    await promise;
  } catch (e) {
    assert.ok(pattern.test(e.message), `erreur inattendue : ${e.message}`);
    return e;
  }
  throw new Error(`aurait dû échouer (${pattern})`);
}

(async () => {
  const app = loadApp({ fastTimers: true });
  const log = app.captureLog();
  const runBinaryOta = app.get("runBinaryOta");
  const runTextOta = app.get("runTextOta");
  const cleanup = () => JSON.parse(app.run("JSON.stringify(otaTargetCleanup)"));
  let confirmAnswers = [];
  let confirmAsked = [];
  app.set("showConfirm", async (message) => {
    confirmAsked.push(message);
    assert.ok(confirmAnswers.length > 0, `confirmation inattendue : ${message}`);
    return confirmAnswers.shift();
  });

  // ── 1. Transfert nominal face à une cible « déployée » ──────────────────
  {
    const fw = makeFirmware(9000);
    // Trois refus « file pleine » (code=3) du companion en cours de route.
    let busyLeft = 3;
    const sim = makeSim(app, {
      hooks: {
        WRITE: ({ n }) => (n % 7 === 0 && busyLeft-- > 0 ? { replyText: null, error: "send error (code=3)" } : undefined),
      },
    });
    const res = await runBinaryOta(prepare(app, sim, fw));
    assert.strictEqual(res.transport, "binary_req");
    assert.ok(Buffer.from(fw).equals(sim.received), "image reçue identique");
    assert.strictEqual(sim.counts.END, 1);
    assert.strictEqual(sim.counts.ABORT || 0, 0, "aucun ABORT sur un transfert abouti");
    assert.strictEqual(sim.ops("txt:reboot").length, 3, "reboot réémis");
    assert.strictEqual(confirmAsked.length, 0, "aucune confirmation sans board= ni marqueur");
    // 9000 octets en chunks de 100, coupés aux frontières de 4096 :
    // 41 + 41 + 9 chunks.
    const chunks = 91;
    assert.strictEqual(sim.counts.WRITE, chunks + 3, "3 soumissions refusées, rejouées");
    assert.strictEqual(res.chunkWriteAttempts, chunks, "les refus « file pleine » ne sont pas des tentatives");
    assert.strictEqual(res.chunkWriteFailures, 0);
    assert.ok(log.some((l) => /identité non vérifiable/.test(l)), "simple note quand l'identité de carte est inconnue");
    assert.strictEqual(cleanup().sessionLeftOpen, false);
  }

  // ── 2. Annulation pendant END : ABORT envoyé ────────────────────────────
  {
    const fw = makeFirmware(3000);
    const sim = makeSim(app, {
      hooks: {
        END: ({ app: a }) => {
          a.run("otaCancelRequested = true");
          return TIMEOUT; // réponse perdue, puis l'utilisateur annule
        },
      },
    });
    await expectReject(runBinaryOta(prepare(app, sim, fw)), /OTA annulée/);
    assert.strictEqual(sim.counts.END, 1, "pas de nouvel END après l'annulation");
    assert.strictEqual(sim.counts.ABORT, 1, "ABORT envoyé : la session ne reste pas ouverte");
    assert.ok(sim.sent.lastIndexOf("ABORT") > sim.sent.lastIndexOf("END"));
    assert.strictEqual(sim.ops("txt:reboot").length, 0);
    const c = cleanup();
    assert.ok(c.abortConfirmed && c.endAttempted, "END émis : le reboot de nettoyage reste interdit");
  }

  // ── 3. Annulation pendant les essais de checkpoint ──────────────────────
  {
    const fw = makeFirmware(9000);
    const sim = makeSim(app, {
      hooks: {
        STATUS: ({ n, app: a }) => {
          if (n === 2) a.run("otaCancelRequested = true");
          return TIMEOUT;
        },
      },
    });
    await expectReject(runBinaryOta(prepare(app, sim, fw)), /OTA annulée/);
    assert.ok(sim.counts.STATUS <= 3, `essais de checkpoint interrompus (${sim.counts.STATUS} STATUS)`);
    assert.strictEqual(sim.counts.ABORT, 1);
    assert.strictEqual(sim.counts.END || 0, 0);
  }

  // ── 4. Annulation en plein flux (comportement déjà en place) ────────────
  {
    const fw = makeFirmware(9000);
    const sim = makeSim(app, {
      hooks: { WRITE: ({ n, app: a }) => { if (n === 5) a.run("otaCancelRequested = true"); } },
    });
    await expectReject(runBinaryOta(prepare(app, sim, fw)), /OTA annulée/);
    assert.strictEqual(sim.counts.ABORT, 1, "un seul ABORT (pas de doublon avec le nettoyage final)");
    assert.ok(sim.counts.WRITE <= 6);
  }

  // ── 5. Cible muette au checkpoint : session laissée ouverte, puis reprise ─
  {
    const fw = makeFirmware(9000);
    // Muette à partir du premier checkpoint (4096 octets reçus), jusqu'à la relance.
    let linkDown = true;
    const sim = makeSim(app, {
      hooks: {
        STATUS: ({ sim: s }) => (linkDown && s.session && s.session.done >= 4096 ? TIMEOUT : undefined),
      },
    });
    const err = await expectReject(runBinaryOta(prepare(app, sim, fw)), /OTA checkpoint failed/);
    assert.strictEqual(err.otaKeepSession, true);
    assert.strictEqual(sim.counts.STATUS, 10, "les 10 essais de checkpoint sont consommés sur des timeouts");
    assert.strictEqual(sim.counts.ABORT || 0, 0, "aucun ABORT sur de simples timeouts");
    assert.ok(sim.session && sim.session.done === 4096, "session intacte côté cible");
    assert.strictEqual(cleanup().sessionLeftOpen, true);
    assert.strictEqual(cleanup().abortAttempted, false);

    // Relance : START répond "already running", l'outil reprend à l'offset atteint.
    linkDown = false;
    sim.sent.length = 0;
    sim.counts = {};
    const res = await runBinaryOta(prepare(app, sim, fw));
    assert.strictEqual(res.transport, "binary_req");
    assert.strictEqual(sim.counts.BEGIN || 0, 0, "pas de BEGIN en reprise");
    assert.ok(Buffer.from(fw).equals(sim.received), "image complète après reprise");
    assert.ok(sim.counts.WRITE < 60, `seule la fin est renvoyée (${sim.counts.WRITE} WRITE)`);
  }

  // ── 6. Session perdue ('OTA idle') : abandon immédiat, nettoyage quand même ─
  {
    const fw = makeFirmware(9000);
    const sim = makeSim(app, {
      hooks: { STATUS: () => ({ replyText: "OTA idle", error: null }) },
    });
    const err = await expectReject(runBinaryOta(prepare(app, sim, fw)), /plus de session OTA/);
    assert.ok(!err.otaKeepSession);
    assert.strictEqual(sim.counts.STATUS, 1, "pas dix essais sur une réponse définitive");
    assert.strictEqual(sim.counts.ABORT, 1, "erreur définitive : nettoyage conservé");
  }

  // ── 7. Réponse STATUS incohérente : erreur définitive après essais, ABORT ─
  {
    const fw = makeFirmware(9000);
    const sim = makeSim(app, {
      hooks: { STATUS: () => ({ replyText: "OTA active 10/123456 nack=miss blk=4096", error: null }) },
    });
    const err = await expectReject(runBinaryOta(prepare(app, sim, fw)), /OTA checkpoint failed/);
    assert.ok(!err.otaKeepSession, "une réponse reçue mais invalide n'est pas un simple timeout");
    assert.strictEqual(sim.counts.ABORT, 1);
  }

  // ── 8. Identité de carte ────────────────────────────────────────────────
  {
    const fw = makeFirmware(3000, "MCOTA-BOARD:rak4631");
    const reply = (board) => `OK - OTA ready (64kB free, blk=4096, gz=1, nack=miss, board=${board})`;

    // Différente, refus de l'utilisateur : rien n'est envoyé, session refermée.
    confirmAnswers = [false];
    confirmAsked = [];
    let sim = makeSim(app, { startReply: reply("heltec_v4") });
    await expectReject(runBinaryOta(prepare(app, sim, fw)), /Image refusée : carte de l'image « rak4631 »/);
    assert.strictEqual(confirmAsked.length, 1);
    assert.ok(/rak4631/.test(confirmAsked[0]) && /heltec_v4/.test(confirmAsked[0]));
    assert.strictEqual(sim.counts.BEGIN || 0, 0);
    assert.strictEqual(sim.counts.WRITE || 0, 0);
    assert.strictEqual(sim.counts.ABORT, 1, "la session armée par START est refermée");

    // Différente, dérogation explicite : le transfert se fait, et la dérogation
    // est transmise à la cible (bit 7 de l'octet ack_every du BEGIN), qui sinon
    // refuserait elle-même l'image.
    const beginAck = [];
    const hooks = { BEGIN: ({ payload }) => { beginAck.push(payload[4]); } };
    confirmAnswers = [true];
    confirmAsked = [];
    sim = makeSim(app, { startReply: reply("heltec_v4"), hooks });
    await runBinaryOta(prepare(app, sim, fw));
    assert.strictEqual(confirmAsked.length, 1);
    assert.ok(Buffer.from(fw).equals(sim.received));
    assert.ok(log.some((l) => /Dérogation/.test(l)));
    assert.deepStrictEqual(beginAck, [0x80 | 4], "BEGIN : anyboard + ack_every inchangé");

    // Identique : aucune question, BEGIN historique.
    confirmAnswers = [];
    confirmAsked = [];
    beginAck.length = 0;
    sim = makeSim(app, { startReply: reply("rak4631"), hooks });
    await runBinaryOta(prepare(app, sim, fw));
    assert.strictEqual(confirmAsked.length, 0);
    assert.ok(Buffer.from(fw).equals(sim.received));
    assert.deepStrictEqual(beginAck, [4]);

    // La cible refuse quand même (outil sans dérogation, ou marqueur vu par elle
    // seule) : son refus arrive par le STATUS, erreur définitive et lisible.
    sim = makeSim(app, {
      startReply: reply("rak4631"),
      hooks: { STATUS: () => ({ replyText: "Err - wrong image: board heltec_v3, node rak4631", error: null }) },
    });
    await expectReject(runBinaryOta(prepare(app, sim, fw)), /Image refusée par la cible : Err - wrong image: board heltec_v3/);

    // Transport texte : même dérogation, en clair dans la commande.
    {
      const begins = [];
      const textHooks = { "ota begin": ({ cmd }) => { begins.push(cmd); } };
      confirmAnswers = [true];
      sim = makeSim(app, { startReply: reply("heltec_v4"), textHooks });
      await runTextOta({ ...prepare(app, sim, fw), chunkSizeInput: 60 });
      assert.ok(/^ota begin 3000 [0-9a-f]{32} \d+ anyboard$/.test(begins[0]), begins[0]);
      begins.length = 0;
      sim = makeSim(app, { startReply: reply("rak4631"), textHooks });
      await runTextOta({ ...prepare(app, sim, fw), chunkSizeInput: 60 });
      assert.ok(/^ota begin 3000 [0-9a-f]{32} \d+$/.test(begins[0]), begins[0]);
      confirmAsked = [];
    }

    // Cible sans board= (firmware déployé) avec image marquée, et l'inverse :
    // simple note, aucune question, transfert normal.
    sim = makeSim(app);
    await runBinaryOta(prepare(app, sim, fw));
    sim = makeSim(app, { startReply: reply("heltec_v4") });
    await runBinaryOta(prepare(app, sim, makeFirmware(3000)));
    assert.strictEqual(confirmAsked.length, 0);
    assert.ok(sim.received);
    // … mais une cible qui s'identifie face à une image sans marqueur, c'est
    // peut-être un build sans OTA LoRa : l'avertissement le dit.
    assert.ok(log.some((l) => /ATTENTION : la cible annonce la carte « heltec_v4 » mais l'image ne porte aucun marqueur/.test(l)));
  }

  // ── 9. ESP32 sans décompresseur (gz=0) : image sans magic 0xE9 refusée ───
  {
    const sim = makeSim(app, { startReply: "OK - OTA ready (1280kB free, blk=16384, gz=0, nack=miss)" });
    await expectReject(runBinaryOta(prepare(app, sim, makeFirmware(3000))), /pas une image\s+d'application ESP32/);
    assert.strictEqual(sim.counts.BEGIN || 0, 0);
    assert.strictEqual(sim.counts.ABORT, 1);

    const esp = makeFirmware(3000);
    esp[0] = 0xe9;
    const ok = makeSim(app, { startReply: "OK - OTA ready (1280kB free, blk=16384, gz=0, nack=miss)" });
    await runBinaryOta(prepare(app, ok, esp));
    assert.ok(Buffer.from(esp).equals(ok.received));
  }

  // ── 10. Transport texte : nominal, annulation pendant END, cible muette ──
  {
    const fw = makeFirmware(600);
    const textParams = (sim) => ({ ...prepare(app, sim, fw), chunkSizeInput: 60 });

    let sim = makeSim(app, { startReply: "OK" });
    const res = await runTextOta(textParams(sim));
    assert.strictEqual(res.transport, "text_cmd");
    assert.ok(Buffer.from(fw).equals(sim.received));
    assert.strictEqual(sim.ops("txt:ota abort").length, 0);

    sim = makeSim(app, {
      startReply: "OK",
      textHooks: {
        "ota end": ({ app: a }) => {
          a.run("otaCancelRequested = true");
          return { reply: null, error: "timeout waiting reply to 'ota end'" };
        },
      },
    });
    await expectReject(runTextOta(textParams(sim)), /OTA annulée/);
    assert.strictEqual(sim.ops("txt:ota abort").length, 1, "'ota abort' envoyé après une annulation pendant END");

    // Checkpoints sans réponse et STATUS muet : session laissée ouverte.
    sim = makeSim(app, {
      startReply: "OK",
      textHooks: {
        "ota write": () => ({ reply: null, error: "send error (code=2)" }),
        "ota status": () => ({ reply: null, error: "timeout waiting reply to 'ota status'" }),
      },
    });
    const silent = await expectReject(runTextOta(textParams(sim)), /OTA write failed/);
    assert.strictEqual(silent.otaKeepSession, true);
    assert.strictEqual(sim.ops("txt:ota abort").length, 0, "pas d'abort sur de simples silences");

    // 'Err - OTA not started' : abandon immédiat.
    sim = makeSim(app, {
      startReply: "OK",
      textHooks: { "ota write": () => ({ reply: "Err - OTA not started", error: null }) },
    });
    await expectReject(runTextOta(textParams(sim)), /plus de session OTA/);
    assert.strictEqual(sim.counts["txt:ota write"], 1, "pas dix essais");
    assert.strictEqual(sim.ops("txt:ota abort").length, 1);
  }

  // ── 11. Sonde de bascule : annulation prise en compte ────────────────────
  {
    const probeTargetReachable = app.get("probeTargetReachable");
    const sim = makeSim(app, { hooks: { STATUS: () => TIMEOUT } });
    prepare(app, sim, makeFirmware(100));
    app.run("otaCancelRequested = true");
    const t0 = Date.now();
    const probe = await probeTargetReachable(TARGET, TARGET_FULL, 14000);
    assert.strictEqual(probe.ok, false);
    assert.strictEqual(probe.cancelled, true);
    assert.strictEqual(sim.sent.length, 0, "aucune sonde émise une fois l'annulation demandée");
    assert.ok(Date.now() - t0 < 2000);
    app.run("otaCancelRequested = false");

    // Sans annulation, la sonde répond comme avant.
    const live = makeSim(app);
    prepare(app, live, makeFirmware(100));
    const reached = await probeTargetReachable(TARGET, TARGET_FULL, 14000);
    assert.strictEqual(reached.ok, true);
    assert.strictEqual(reached.via, "binaire");
  }

  // ── 12. Reboot manuel : pas de « succès » si l'émission échoue ───────────
  {
    const sendRemoteReboot = app.get("sendRemoteReboot");
    const sim = makeSim(app);
    prepare(app, sim, makeFirmware(100));
    sim.client.resolveTargetFullKeyForBinary = async () => "";
    sim.client.sendRepeaterCmdNoReply = async () => "send error (code=2)";
    log.length = 0;
    const failed = await sendRemoteReboot(TARGET);
    assert.strictEqual(failed.error, true);
    assert.ok(!log.some((l) => /envoyé avec succès/.test(l)), "plus de faux succès");

    sim.client.sendRepeaterCmdNoReply = async () => null;
    const ok = await sendRemoteReboot(TARGET);
    assert.strictEqual(ok.error, false);
    assert.ok(log.some((l) => /envoyé avec succès/.test(l)));
  }

  // ── 13. sendCommand : l'attente ne fuit pas si l'envoi échoue ────────────
  {
    const MeshCoreSerialClient = app.get("MeshCoreSerialClient");
    const c = new MeshCoreSerialClient(() => {});
    await assert.rejects(c.sendCommand(Uint8Array.of(0x0a), ["ok", "error"], null, 5000), /non connecté/);
    assert.strictEqual(c.waiters.length, 0, "aucune attente orpheline après un envoi impossible");
    // Envoi réussi : l'attente reste armée jusqu'à la réponse.
    c.connected = true;
    c.writeRaw = async () => {};
    const pending = c.sendCommand(Uint8Array.of(0x0a), ["ok"], null, 5000);
    await new Promise((r) => setImmediate(r));
    assert.strictEqual(c.waiters.length, 1);
    c.emit("ok", { n: 1 });
    assert.strictEqual((await pending).type, "ok");
    assert.strictEqual(c.waiters.length, 0);
  }

  // ── 14. Minuterie de cadence : Web Worker, avec repli sur setTimeout ─────
  {
    // Sans Worker (file://, contexte de test) : setTimeout, comme avant.
    assert.strictEqual(app.get("timerWorkerActive")(), false);
    await app.get("sleep")(5);

    // Faux Worker : même protocole que le vrai ({ id, ms } -> id).
    const workers = [];
    class FakeWorker {
      constructor(url) {
        this.url = url;
        this.posted = [];
        this.terminated = false;
        workers.push(this);
      }
      postMessage(d) {
        this.posted.push(d);
        if (this.mute) return;
        setTimeout(() => { if (!this.terminated) this.onmessage({ data: d.id }); }, d.ms);
      }
      terminate() { this.terminated = true; }
    }
    const withWorker = loadApp({ globals: { Worker: FakeWorker } });
    const wSleep = withWorker.get("sleep");
    const wActive = withWorker.get("timerWorkerActive");
    assert.strictEqual(workers.length, 1, "worker créé au chargement");
    assert.strictEqual(wActive(), false, "pas utilisé avant d'avoir répondu au ping");
    await wSleep(1); // avant le ping : setTimeout de la page
    await new Promise((r) => setTimeout(r, 5));
    assert.strictEqual(wActive(), true, "ping reçu");
    const before = workers[0].posted.length;
    const t0 = Date.now();
    await wSleep(30);
    assert.ok(Date.now() - t0 >= 25, "le délai demandé est respecté");
    assert.strictEqual(workers[0].posted.length, before + 1, "temporisation confiée au worker");
    assert.strictEqual(workers[0].posted[before].ms, 30);

    // Worker en panne pendant une attente : l'attente est relâchée, puis repli.
    workers[0].mute = true;
    const stuck = wSleep(60000);
    workers[0].onerror(new Error("worker mort"));
    await Promise.race([
      stuck,
      new Promise((_, reject) => setTimeout(() => reject(new Error("sleep() resté bloqué après la panne du worker")), 1000)),
    ]);
    assert.strictEqual(wActive(), false);
    assert.strictEqual(workers[0].terminated, true);
    await wSleep(2);
    assert.strictEqual(workers.length, 1, "pas de nouveau worker après une panne");
  }

  console.log("web_ota_otg session (annulation / reprise / carte / compat): OK");
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
