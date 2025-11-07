require('dotenv').config();

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const { Pool } = require('pg');
const path = require('path');
const { exec } = require('child_process');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const MQTT_URL = process.env.MQTT_URL || 'mqtt://localhost:1883';
const MQTT_TOPIC = process.env.MQTT_TOPIC || 'BivicomData2'; // Only subscribe to this topic
const PORT = process.env.PORT || 3000;

const PG_CONFIG = {
  host: process.env.PG_HOST || 'localhost',
  port: process.env.PG_PORT || 5432,
  user: process.env.PG_USER || 'boreal_user',
  password: process.env.PG_PASSWORD || 'password',
  database: process.env.PG_DATABASE || 'boreal_app',
};
const pool = new Pool(PG_CONFIG);

// parse JSON bodies for PUT/POST requests
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

//--- Map serial number to IP for pinging devices (kept for /api/ping) ---
const deviceIPMapping = {
  'B452A25032102': '10.0.0.42',
  // Add more serial_number: IP pairs as needed
};

// Note about expected DB schema (create these tables if you don't have them):
// -- device_settings:
// CREATE TABLE device_settings (
//   serial_number TEXT PRIMARY KEY,
//   reverse_indicator BOOLEAN DEFAULT FALSE,
//   thresholds JSONB DEFAULT '{}'::jsonb
// );
//
// -- indicators:
// CREATE TABLE indicators (
//   id SERIAL PRIMARY KEY,       -- or TEXT if you use string ids
//   serial_number TEXT NOT NULL, -- device serial the indicator is associated with
//   name TEXT NOT NULL,
//   position INT                 -- optional ordering
// );
//
// Adjust queries below if your schema differs.

//--- Helper to robustly extract LOS readings from params ---
function extractCanonicalLos(params) {
  function canonicalKey(k) {
    return k.toLowerCase().replace(/[\s\-\(\)]/g, '');
  }
  const fieldVariants = {
    los_temp: ['LoS-Temp(c)'],
    los_rx_light: ['LoS-Rx Light'],
    los_r2: ['LoS- R2', 'LoS-R2', 'LoS - R2'],
    los_heartbeat: ['LoS-HeartBeat', 'LoS- HeartBeat'],
    los_ppm: ['LoS - PPM', 'LoS- PPM', 'LoS-PPM'],
  };
  const result = {};
  for (const [field, variants] of Object.entries(fieldVariants)) {
    for (const key of Object.keys(params)) {
      for (const variant of variants) {
        if (canonicalKey(key) === canonicalKey(variant)) {
          result[field] = params[key];
          break;
        }
      }
      if (result[field] !== undefined) break;
    }
  }
  return result;
}

//--- Ping endpoint (/api/ping/:serialNumber) ---
app.get('/api/ping/:serialNumber', (req, res) => {
  const { serialNumber } = req.params;
  const deviceIP = deviceIPMapping[serialNumber];
  if (!deviceIP) {
    return res.status(404).json({ error: 'Device not found' });
  }
  // use -n on Windows, -c on Unix-like systems; keep -n for compatibility with original code
  exec(`ping -n 2 ${deviceIP}`, (error, stdout, stderr) => {
    if (error) return res.status(500).json({ status: 'offline' });
    return res.status(200).json({ status: 'online' });
  });
});

//--- List all remote stations ---
app.get('/api/remote_stations', async (req, res) => {
  try {
    const result = await pool.query('SELECT * FROM remote_stations');
    res.json(result.rows);
  } catch (error) {
    console.error('Error fetching data:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

//--- Update remote station name ---
app.put('/api/remote_stations/:id', async (req, res) => {
  const { id } = req.params;
  const { name } = req.body;

  try {
      const result = await pool.query(
          'UPDATE remote_stations SET name = $1 WHERE id = $2 RETURNING *',
          [name, id]
      );
      if (result.rowCount === 0) {
          return res.status(404).json({ error: 'Remote station not found' });
      }
      res.json(result.rows[0]);
  } catch (error) {
      console.error('Error updating remote station name:', error);
      res.status(500).json({ error: 'Internal server error' });
  }
});

//--- Get LOS readings, optionally filtered and paginated (reads from DB) ---
app.get('/api/los', async (req, res) => {
  const { from, to, limit, offset, serial_number } = req.query;
  let parsedLimit = 500;
  if (limit) {
    const n = parseInt(limit, 10);
    if (!Number.isNaN(n) && n > 0 && n <= 5000) parsedLimit = n;
  }
  let parsedOffset = 0;
  if (offset) {
    const n = parseInt(offset, 10);
    if (!Number.isNaN(n) && n >= 0) parsedOffset = n;
  }

  try {
    let sql = 'SELECT * FROM los_data WHERE 1=1';
    const params = [];
    let idx = 1;
    if (serial_number) {
      sql += ` AND serial_number = $${idx++}`;
      params.push(serial_number);
    }
    if (from) {
      sql += ` AND recorded_at >= $${idx++}`;
      params.push(from);
    }
    if (to) {
      sql += ` AND recorded_at <= $${idx++}`;
      params.push(to);
    }
    sql += ` ORDER BY recorded_at DESC LIMIT $${idx++} OFFSET $${idx++}`;
    params.push(parsedLimit, parsedOffset);

    const rows = (await pool.query(sql, params)).rows;
    res.json({ ok: true, rows });
  } catch (err) {
    console.error('GET /api/los error:', err && err.message ? err.message : err);
    res.status(500).json({ ok: false, error: 'Failed to query database' });
  }
});

/*
  SETTINGS endpoints (GET/PUT) to be used by the SettingsPage in the app.
  - GET /api/thresholds/:serialNumber      -> returns thresholds JSON (e.g. { DI1: 50, DI2: 10, ... })
  - PUT /api/thresholds/:serialNumber      -> upsert thresholds JSON body
  - GET /api/indicators/:serialNumber      -> returns indicators array [{ id, name }, ...]
  - PUT /api/indicators/:id                -> update indicator name { name: '...' }
  - PUT /api/reverse-indicator/:serialNumber -> upsert reverse_indicator boolean { isReversed: true/false }
*/

// GET thresholds (return rows array)
app.get('/api/thresholds/:serialNumber', async (req, res) => {
    const { serialNumber } = req.params;
    try {
        const result = await pool.query(
            'SELECT indicator, threshold FROM thresholds WHERE serial_number = $1',
            [serialNumber]
        );
        const thresholds = {};
        result.rows.forEach((row) => {
            thresholds[row.indicator] = row.threshold;
        });
        res.json(thresholds);
    } catch (error) {
        console.error('Error fetching thresholds:', error);
        res.status(500).json({ error: 'Failed to fetch thresholds' });
    }
});

// PUT thresholds (replace entire thresholds JSON)
app.put('/api/thresholds/:serialNumber', async (req, res) => {
  const { serialNumber } = req.params;
  const thresholds = req.body || {}; // expected to be an object like { DI1: 10, DI2: 5 }
  try {
    const sql = `
      INSERT INTO thresholds (serial_number, thresholds)
      VALUES ($1, $2::jsonb)
      ON CONFLICT (serial_number) DO UPDATE
        SET thresholds = EXCLUDED.thresholds
    `;
    await pool.query(sql, [serialNumber, thresholds]);
    return res.json({ ok: true, thresholds });
  } catch (err) {
    console.error('PUT /api/thresholds error:', err && err.message ? err.message : err);
    return res.status(500).json({ error: 'Failed to save thresholds' });
  }
});

// GET indicators associated with a serialNumber
app.get('/api/indicators/:serialNumber', async (req, res) => {
  const { serialNumber } = req.params;
  try {
    // adjust columns/names according to your indicators table schema
    const sql = 'SELECT id, name FROM indicators WHERE serial_number = $1 ORDER BY position NULLS LAST, id';
    const result = await pool.query(sql, [serialNumber]);
    return res.json(result.rows || []);
  } catch (err) {
    console.error('GET /api/indicators error:', err && err.message ? err.message : err);
    return res.status(500).json({ error: 'Failed to fetch indicators' });
  }
});

// PUT update indicator name by id
app.put('/api/indicators/:id', async (req, res) => {
  const { id } = req.params;
  const { name } = req.body || {};
  if (typeof name !== 'string' || name.trim() === '') {
    return res.status(400).json({ error: 'Invalid name' });
  }
  try {
    const sql = 'UPDATE indicators SET name = $1 WHERE id = $2';
    const result = await pool.query(sql, [name.trim(), id]);
    if (result.rowCount === 0) {
      return res.status(404).json({ error: 'Indicator not found' });
    }
    return res.json({ ok: true, id, name: name.trim() });
  } catch (err) {
    console.error('PUT /api/indicators error:', err && err.message ? err.message : err);
    return res.status(500).json({ error: 'Failed to update indicator' });
  }
});

// PUT update reverse-indicator flag for device
app.put('/api/reverse-indicator/:serialNumber', async (req, res) => {
  const { serialNumber } = req.params;
  const { isReversed } = req.body || {};
  if (typeof isReversed !== 'boolean') {
    return res.status(400).json({ error: 'isReversed must be boolean' });
  }
  try {
    const sql = `
      INSERT INTO reverse_indicator (serial_number, reverse_indicator)
      VALUES ($1, $2)
      ON CONFLICT (serial_number) DO UPDATE
        SET reverse_indicator = EXCLUDED.reverse_indicator
    `;
    await pool.query(sql, [serialNumber, isReversed]);
    return res.json({ ok: true, serialNumber, reverseIndicator: isReversed });
  } catch (err) {
    console.error('PUT /api/reverse-indicator error:', err && err.message ? err.message : err);
    return res.status(500).json({ error: 'Failed to update reverse indicator' });
  }
});

app.post('/api/save-token', async (req, res) => {
  const { token } = req.body;
  console.log(token);
  if (!token) return res.status(400).send('Token is required');

  try {
    await pool.query('INSERT INTO mobile_devices (token) VALUES ($1) ON CONFLICT (token) DO NOTHING', [token]);
    res.status(200).send('Token saved successfully');
  } catch (error) {
    console.error('🔥 Database error:', error);
    res.status(500).send('Internal server error');
  }
});


//--- Socket.IO: real-time updates ---
io.on('connection', (socket) => {
  console.log('Web client connected, id=', socket.id);
  socket.on('disconnect', () => {
    console.log('Web client disconnected, id=', socket.id);
  });
});

//--- MQTT logic ---
// Subscribe only to MQTT_TOPIC and forward readings to frontend.
// No DB inserts are performed for incoming MQTT messages.
const mqttOptions = {};
if (process.env.MQTT_USERNAME) mqttOptions.username = process.env.MQTT_USERNAME;
if (process.env.MQTT_PASSWORD) mqttOptions.password = process.env.MQTT_PASSWORD;
const client = mqtt.connect(MQTT_URL, mqttOptions);

client.on('connect', () => {
  console.log('Connected to MQTT broker');
  client.subscribe(MQTT_TOPIC, { qos: 0 }, (err) => {
    if (err) {
      console.error(`Subscribe error on topic "${MQTT_TOPIC}":`, err);
    } else {
      console.log(`Subscribed to: ${MQTT_TOPIC}`);
    }
  });
});

client.on('message', (topic, payloadBuffer) => {
  const payloadString = payloadBuffer.toString();
  const timestamp = new Date().toISOString();

  let payload = payloadString;
  try {
    payload = JSON.parse(payloadString);
  } catch (e) {
    // keep as string if not JSON
  }

  // Only handle messages from the single subscribed topic (exact match)
  if (topic !== MQTT_TOPIC) {
    return;
  }

  // Robust param extraction
  let params = null;
  if (payload && typeof payload === 'object') {
    params = (payload.params && typeof payload.params === 'object') ? payload.params : payload;
  }
  if (!params) params = {};

  const los = extractCanonicalLos(params);

  // Try to determine serial number from payload if present, otherwise undefined
  const serial_number =
    (payload && payload.serial_number) ||
    (payload && payload.serial) ||
    (params && params.serial_number) ||
    (params && params.serial) ||
    undefined;

  // Emit to frontend (include topic, serial_number if known, payload, parsed los, and timestamp)
  io.emit('mqtt_message', { topic, serial_number, payload, los, received_at: timestamp });

  console.log(`[${timestamp}] ${topic}${serial_number ? '/' + serial_number : ''} ->`, JSON.stringify(los));
});

client.on('error', (err) => {
  console.error('MQTT error:', err && err.message ? err.message : err);
});

server.listen(PORT, () => {
  console.log(`Web server listening on http://localhost:${PORT}`);
});

//--- DB insert helper, includes serial_number ---
async function insertLosData(los, timestamp, serial_number) {
  const sql = `
    INSERT INTO los_data (
      serial_number, los_temp, los_rx_light, los_r2, los_heartbeat, los_ppm, recorded_at
    ) VALUES ($1, $2, $3, $4, $5, $6, $7)
  `;
  await pool.query(sql, [
    serial_number,
    los.los_temp,
    los.los_rx_light,
    los.los_r2,
    los.los_heartbeat,
    los.los_ppm,
    timestamp,
  ]);
}