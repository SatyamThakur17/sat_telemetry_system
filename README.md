# 🚀 Satellite Telemetry Ingestion System (PostgreSQL + PL/pgSQL)

This repository contains the backend database schema and PL/pgSQL logic
for a real-time DVB-S2 satellite telemetry ingestion and alerting
system.

------------------------------------------------------------------------

## 📡 Architecture Overview

1.  DVB-S2 Decoder pushes JSON packets\
2.  `sp_ingest_batch()` inserts rows into `telemetry`\
3.  `trg_telemetry_alerts` trigger evaluates thresholds\
4.  Alerts inserted into `alerts` table\
5.  `is_anomaly` flag set inline\
6.  Dashboard queries telemetry + alerts

------------------------------------------------------------------------

# 🗄️ 1️⃣ Telemetry Table

``` sql
CREATE TABLE telemetry (
  packet_id         UUID PRIMARY KEY,
  sequence_number   BIGINT NOT NULL,
  timestamp_utc     TIMESTAMPTZ NOT NULL,
  satellite_id      VARCHAR(20) NOT NULL,
  subsystem         VARCHAR(10) NOT NULL,

  battery_voltage   NUMERIC(6,3),
  solar_panel_current NUMERIC(6,3),
  battery_temp      NUMERIC(6,2),
  bus_temp          NUMERIC(6,2),
  payload_temp      NUMERIC(6,2),

  gyro_x            NUMERIC(7,4),
  gyro_y            NUMERIC(7,4),
  gyro_z            NUMERIC(7,4),

  attitude_mode     VARCHAR(10),
  camera_status     VARCHAR(3),
  data_rate_mbps    NUMERIC(7,3),

  uplink_snr        NUMERIC(6,2),
  downlink_snr      NUMERIC(6,2),
  packet_loss_rate  NUMERIC(8,5),

  crc_status        VARCHAR(3) DEFAULT 'OK',
  is_anomaly        SMALLINT DEFAULT 0,
  ingested_at       TIMESTAMPTZ DEFAULT NOW()
);
```

------------------------------------------------------------------------

# 🚨 2️⃣ Alerts Table

``` sql
CREATE TABLE alerts (
  alert_id     BIGSERIAL PRIMARY KEY,
  packet_id    UUID REFERENCES telemetry(packet_id),
  satellite_id VARCHAR(20),
  alert_type   VARCHAR(30),
  severity     VARCHAR(10),
  message      TEXT,
  field_name   VARCHAR(30),
  field_value  NUMERIC,
  triggered_at TIMESTAMPTZ DEFAULT NOW()
);
```

------------------------------------------------------------------------

# ⚙️ 3️⃣ Alert Trigger Function

``` sql
CREATE OR REPLACE FUNCTION fn_check_telemetry_alerts()
RETURNS TRIGGER AS
$$
DECLARE
  v_severity VARCHAR(10);
BEGIN

  -- LOW BATTERY
  IF NEW.battery_voltage IS NOT NULL
     AND NEW.battery_voltage < 25.5 THEN

    v_severity := CASE
                    WHEN NEW.battery_voltage < 24
                    THEN 'CRITICAL'
                    ELSE 'WARNING'
                  END;

    INSERT INTO alerts(packet_id, satellite_id, alert_type,
                       severity, message, field_name, field_value)
    VALUES (
      NEW.packet_id,
      NEW.satellite_id,
      'LOW_BATTERY',
      v_severity,
      format('Battery voltage %.3fV below threshold',
             NEW.battery_voltage),
      'battery_voltage',
      NEW.battery_voltage
    );

    NEW.is_anomaly := 1;
  END IF;

  -- BUS OVER TEMPERATURE
  IF NEW.bus_temp IS NOT NULL
     AND NEW.bus_temp > 65 THEN

    v_severity := CASE
                    WHEN NEW.bus_temp > 72
                    THEN 'CRITICAL'
                    ELSE 'WARNING'
                  END;

    INSERT INTO alerts(packet_id, satellite_id, alert_type,
                       severity, message, field_name, field_value)
    VALUES (
      NEW.packet_id,
      NEW.satellite_id,
      'OVER_TEMP',
      v_severity,
      format('Bus temp %.2f°C exceeds 65°C limit',
             NEW.bus_temp),
      'bus_temp',
      NEW.bus_temp
    );

    NEW.is_anomaly := 1;
  END IF;

  -- HIGH PACKET LOSS
  IF NEW.packet_loss_rate IS NOT NULL
     AND NEW.packet_loss_rate > 0.05 THEN

    INSERT INTO alerts(packet_id, satellite_id, alert_type,
                       severity, message, field_name, field_value)
    VALUES (
      NEW.packet_id,
      NEW.satellite_id,
      'HIGH_PKT_LOSS',
      'WARNING',
      format('Packet loss %.4f exceeds 5%% threshold',
             NEW.packet_loss_rate),
      'packet_loss_rate',
      NEW.packet_loss_rate
    );

    NEW.is_anomaly := 1;
  END IF;

  -- GYRO SPIKE
  IF NEW.gyro_x IS NOT NULL
     AND (
          ABS(NEW.gyro_x) > 0.45 OR
          ABS(NEW.gyro_y) > 0.45 OR
          ABS(NEW.gyro_z) > 0.45
         ) THEN

    INSERT INTO alerts(packet_id, satellite_id, alert_type,
                       severity, message, field_name, field_value)
    VALUES (
      NEW.packet_id,
      NEW.satellite_id,
      'GYRO_SPIKE',
      'WARNING',
      format('Gyro spike x=%.3f y=%.3f z=%.3f',
             NEW.gyro_x, NEW.gyro_y, NEW.gyro_z),
      'gyro_x',
      NEW.gyro_x
    );

    NEW.is_anomaly := 1;
  END IF;

  RETURN NEW;
END;
$$ LANGUAGE plpgsql;
```

------------------------------------------------------------------------

# 🔗 4️⃣ Attach Trigger

``` sql
CREATE TRIGGER trg_telemetry_alerts
BEFORE INSERT ON telemetry
FOR EACH ROW
EXECUTE FUNCTION fn_check_telemetry_alerts();
```

------------------------------------------------------------------------

# 📦 5️⃣ Batch JSON Ingestion Procedure

``` sql
CREATE OR REPLACE PROCEDURE sp_ingest_batch(p_packets JSONB)
LANGUAGE plpgsql
AS
$$
BEGIN
  INSERT INTO telemetry (
    packet_id,
    sequence_number,
    timestamp_utc,
    satellite_id,
    subsystem,
    battery_voltage,
    bus_temp,
    packet_loss_rate
  )
  SELECT
    (e->>'packet_id')::UUID,
    (e->>'sequence_number')::BIGINT,
    (e->>'timestamp_utc')::TIMESTAMPTZ,
    e->>'satellite_id',
    e->>'subsystem',
    (e->'telemetry'->>'battery_voltage')::NUMERIC,
    (e->'telemetry'->>'bus_temp')::NUMERIC,
    (e->'telemetry'->>'packet_loss_rate')::NUMERIC
  FROM jsonb_array_elements(p_packets) e;

END;
$$;
```

------------------------------------------------------------------------

# 📊 Example Queries

``` sql
-- Last 20 packets
SELECT * FROM telemetry
ORDER BY sequence_number DESC
LIMIT 20;

-- Anomalies only
SELECT * FROM telemetry
WHERE is_anomaly = 1
ORDER BY timestamp_utc DESC;
```

------------------------------------------------------------------------

## 🧠 Author

Built as a real-time satellite telemetry simulation backend using
PostgreSQL + PL/pgSQL.
