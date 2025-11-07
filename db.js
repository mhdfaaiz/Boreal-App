// Assumes you have: const { Pool } = require('pg'); const pool = new Pool({ ... });

/**
 * Insert LOS data row given a "los" object and timestamp.
 * los: { los_temp, los_rx_light, los_r2, los_heartbeat, los_ppm }
 * timestamp: ISO string
 */
async function insertLosData(los, timestamp) {
  const sql = `
    INSERT INTO los_data (
      los_temp, los_rx_light, los_r2, los_heartbeat, los_ppm, recorded_at
    ) VALUES ($1, $2, $3, $4, $5, $6)
  `;
  await pool.query(sql, [
    los.los_temp,
    los.los_rx_light,
    los.los_r2,
    los.los_heartbeat,
    los.los_ppm,
    timestamp,
  ]);
}

module.exports = { insertLosData };