const express = require("express");
const fs = require("fs");
const path = require("path");
const https = require("https");

const app = express();

// Configuración (se puede cambiar con variables de entorno)
const PORT = process.env.PORT || 3000;
const API_URL = (process.env.API_URL || "http://localhost:8080").replace(/\/$/, "");
const API_TOKEN = process.env.API_TOKEN || "";
const CERT_DIR = process.env.CERT_DIR || path.join(__dirname, "..", "certs");

// Sirve la página web de la carpeta public
app.use(express.static(path.join(__dirname, "public")));

// Pide los datos a API_Central
app.get("/api/state", async (req, res) => {
  try {
    const respuesta = await fetch(`${API_URL}/api/state`, {
      headers: { "X-Token": API_TOKEN },
      signal: AbortSignal.timeout(3000),
    });
    if (!respuesta.ok) throw new Error(`API_Central respondió ${respuesta.status}`);
    res.json(await respuesta.json());
  } catch (error) {
    console.error(`Error consultando API_Central: ${error.message}`);
    res.status(502).json({ error: "Imposible conectar con WM_Central" });
  }
});

const keyFile = path.join(CERT_DIR, "key.pem");
const certFile = path.join(CERT_DIR, "cert.pem");

if (fs.existsSync(keyFile) && fs.existsSync(certFile)) {
  const opciones = { key: fs.readFileSync(keyFile), cert: fs.readFileSync(certFile) };
  https.createServer(opciones, app).listen(PORT, () => {
    console.log(`WM_Front en https://localhost:${PORT} (API: ${API_URL})`);
  });
} else {
  app.listen(PORT, () => {
    console.log(`WM_Front en http://localhost:${PORT} (API: ${API_URL})`);
  });
}