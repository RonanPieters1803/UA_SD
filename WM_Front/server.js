const express = require("express");
const fs = require("fs");
const path = require("path");
const https = require("https");
require("dotenv").config({
  path: require("path").resolve(__dirname, "../.env")
});

const app = express();
const PORT = process.env.PORT || 8080;
const API_URL = (process.env.API_URL || "http://localhost:8080").replace(/\/+$/, "");
const API_TOKEN = process.env.API_TOKEN;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN;
const CERT_DIR = process.env.CERT_DIR || path.join(__dirname, "..", "certs");
const REQUEST_TIMEOUT_MS = Number(process.env.API_TIMEOUT_MS || 5000);

app.disable("x-powered-by");
app.use(express.json({ limit: "16kb" }));
app.use(express.static(path.join(__dirname, "public"), { etag: true, maxAge: 0 }));

async function centralRequest(endpoint, { method = "GET", body, token = API_TOKEN } = {}) {
  const headers = { Accept: "application/json", "X-Token": token };
  if (body !== undefined) headers["Content-Type"] = "application/json";

  const response = await fetch(`${API_URL}${endpoint}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });

  const text = await response.text();
  let data;
  try { data = text ? JSON.parse(text) : {}; }
  catch { throw new Error("API_Central devolvió una respuesta no válida"); }

  if (!response.ok) {
    const error = new Error(data.error || data.message || `API_Central respondió ${response.status}`);
    error.status = response.status;
    throw error;
  }
  return data;
}

function handleProxyError(res, error) {
  console.error(`Error consultando API_Central: ${error.message}`);
  // Sin status: API_Central no contesta. Con status: su mensaje explica qué falla (p. ej. 503 = WM_Central caída)
  const status = error.status || 502;
  res.status(status).json({
    error: error.status ? error.message : "API_Central no está disponible. El resto del sistema puede continuar.",
  });
}

app.get("/api/health", (_req, res) => res.json({ ok: true, service: "WM_Front" }));

app.get("/api/state", async (_req, res) => {
  try {
    res.json(await centralRequest("/api/state"));
  } catch (error) {
    handleProxyError(res, error);
  }
});

app.post("/api/command", async (req, res) => {
  const { action, ws_id, duration } = req.body || {};
  if (!["START", "BLOCK", "ACTIVATE"].includes(String(action).toUpperCase()) ||
      typeof ws_id !== "string" || !ws_id.trim()) {
    return res.status(400).json({ ok: false, message: "Acción o identificador de WS no válido" });
  }
  try {
    const data = await centralRequest("/api/command", {
      method: "POST",
      token: ADMIN_TOKEN,
      body: { action: String(action).toUpperCase(), ws_id: ws_id.trim(), duration },
    });
    res.json(data);
  } catch (error) {
    handleProxyError(res, error);
  }
});

app.post("/api/revoke", async (req, res) => {
  const ws_id = String((req.body || {}).ws_id || "").trim();
  if (!ws_id) return res.status(400).json({ ok: false, message: "ws_id es obligatorio" });
  try {
    await centralRequest(`/api/stations/${encodeURIComponent(ws_id)}/key`, { method: "DELETE", token: ADMIN_TOKEN });
    res.json({ ok: true, message: `Claves de ${ws_id} revocadas` });
  } catch (error) {
    handleProxyError(res, error);
  }
});

app.post("/api/operators", async (req, res) => {
  const operator_id = String((req.body || {}).operator_id || "").trim();
  if (!operator_id) return res.status(400).json({ ok: false, message: "operator_id es obligatorio" });
  try {
    res.json(await centralRequest("/api/operators", {
      method: "POST", token: ADMIN_TOKEN, body: { operator_id },
    }));
  } catch (error) {
    handleProxyError(res, error);
  }
});

app.use((error, _req, res, _next) => {
  if (error instanceof SyntaxError && "body" in error) {
    return res.status(400).json({ error: "JSON no válido" });
  }
  console.error(error);
  res.status(500).json({ error: "Error interno de WM_Front" });
});

const keyFile = path.join(CERT_DIR, "key.pem");
const certFile = path.join(CERT_DIR, "cert.pem");
if (fs.existsSync(keyFile) && fs.existsSync(certFile)) {
  https.createServer({
    key: fs.readFileSync(keyFile),
    cert: fs.readFileSync(certFile),
  }, app).listen(PORT, "0.0.0.0", () => {
    console.log(`WM_Front HTTPS en puerto ${PORT}; API_Central: ${API_URL}`);
  });
} else {
  app.listen(PORT, "0.0.0.0", () => {
    console.log(`WM_Front HTTP en puerto ${PORT}; API_Central: ${API_URL}`);
  });
}
