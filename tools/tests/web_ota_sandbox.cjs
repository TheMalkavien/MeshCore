// Charge tools/web_ota_otg/app.js dans un contexte vm avec un DOM minimal, pour
// tester le code livré (pas une copie) sans navigateur ni dépendance.
//
// Utilisé par web_ota_parsers_check.cjs et web_ota_session_check.cjs.
//
//   const { loadApp } = require("./web_ota_sandbox.cjs");
//   const app = loadApp({ fastTimers: true });
//   app.get("parseOtaStatus")("OTA active 1/2");   // lit une liaison du script
//   app.run("otaCancelRequested = true");          // évalue dans le script
//   app.set("client", fakeClient);                 // affecte un `let` du script

const fs = require("fs");
const path = require("path");
const vm = require("vm");

const APP_JS = path.join(__dirname, "..", "web_ota_otg", "app.js");

function makeElement() {
  return {
    textContent: "",
    innerHTML: "",
    value: "",
    disabled: false,
    checked: false,
    hidden: false,
    className: "",
    scrollTop: 0,
    scrollHeight: 0,
    clientHeight: 0,
    style: {},
    files: null,
    options: [],
    selectedIndex: -1,
    dataset: {},
    classList: { add() {}, remove() {}, toggle() { return false; }, contains() { return false; } },
    addEventListener() {},
    removeEventListener() {},
    appendChild() {},
    setAttribute() {},
    focus() {},
    remove() {},
    dispatchEvent() {},
    querySelector: () => makeElement(),
  };
}

function makeLocalStorage() {
  const data = new Map();
  return {
    getItem: (k) => (data.has(k) ? data.get(k) : null),
    setItem: (k, v) => { data.set(k, String(v)); },
    removeItem: (k) => { data.delete(k); },
    clear: () => data.clear(),
    keys: () => Array.from(data.keys()),
  };
}

// fastTimers : les attentes (sleep, pauses entre essais) sont ramenées à un
// tour de boucle, pour dérouler en quelques millisecondes des scénarios qui
// attendent des dizaines de secondes en vrai.
// globals : liaisons supplémentaires du contexte (un faux Worker, par exemple).
function loadApp({ fastTimers = false, globals = {} } = {}) {
  const localStorage = makeLocalStorage();
  const sandbox = {
    console,
    setTimeout: fastTimers ? (fn, _ms, ...args) => setTimeout(fn, 0, ...args) : setTimeout,
    clearTimeout,
    TextEncoder,
    TextDecoder,
    performance,
    Date,
    Math,
    URL,
    Blob,
    localStorage,
    addEventListener() {},
    removeEventListener() {},
    document: {
      visibilityState: "visible",
      activeElement: null,
      body: makeElement(),
      querySelector: () => makeElement(),
      createElement: () => makeElement(),
      addEventListener() {},
      removeEventListener() {},
    },
    navigator: {},
    ...globals,
  };
  sandbox.window = sandbox;
  sandbox.globalThis = sandbox;

  const context = vm.createContext(sandbox);
  vm.runInContext(fs.readFileSync(APP_JS, "utf8"), context, { filename: "app.js" });

  return {
    context,
    localStorage,
    run: (code) => vm.runInContext(code, context),
    get: (name) => vm.runInContext(name, context),
    set: (name, value) => {
      sandbox.__testValue = value;
      vm.runInContext(`${name} = __testValue`, context);
      delete sandbox.__testValue;
    },
    // Journal de l'outil (la zone de texte #log est un stub : on capte appendLog).
    captureLog() {
      const lines = [];
      sandbox.__testLog = (line) => { lines.push(String(line)); };
      vm.runInContext("appendLog = __testLog", context);
      return lines;
    },
  };
}

module.exports = { loadApp };
