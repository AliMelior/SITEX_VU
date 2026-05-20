'use strict';

// Sitex device timestamps are seconds since this epoch
const SITEX_EPOCH_SECS = Math.floor(new Date('2008-01-01T00:00:00.000Z').getTime() / 1000);

/**
 * Convert a JS Date to Sitex timestamp (seconds since 2008-01-01 UTC)
 */
function toSitexTimestamp(date = new Date()) {
  return Math.max(0, Math.floor(date.getTime() / 1000) - SITEX_EPOCH_SECS);
}

/**
 * Convert a Sitex timestamp back to a JS Date
 */
function fromSitexTimestamp(secs) {
  return new Date((SITEX_EPOCH_SECS + secs) * 1000);
}

/**
 * Parse the 256-byte binary ap.cnf configuration blob
 * Returned by GET /ap/config?uid={uid}
 *
 * Layout:
 *   0–49    HostName (ASCII null-terminated)
 *   50–99   Url (ASCII null-terminated)
 *   100–103 HeartbeatSeconds (UInt32 Little-Endian)
 *   104–153 NtpServer (ASCII null-terminated)
 *   154–157 NtpSyncInterval (UInt32 Big-Endian)
 *   158–161 MaxLogFile (UInt32 Big-Endian)
 *   162–165 MaxLogTime (UInt32 Big-Endian)
 *   166–169 FirmwareAccesspoint (UInt32 Big-Endian)
 *   170–173 FirmwareSnackComputer (UInt32 Big-Endian)
 *   174–177 FirmwarePT1000 (UInt32 Big-Endian)
 *   178–179 UtcOffsetMinutes (Int16 Big-Endian)
 *   180–255 Reserved (zeros)
 */
function parseApConfig(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 180) return null;
  try {
    return {
      hostName:             buffer.slice(0, 50).toString('ascii').split('\0')[0],
      url:                  buffer.slice(50, 100).toString('ascii').split('\0')[0],
      heartbeatSeconds:     buffer.readUInt32LE(100),
      ntpServer:            buffer.slice(104, 154).toString('ascii').split('\0')[0],
      ntpSyncInterval:      buffer.readUInt32BE(154),
      maxLogFile:           buffer.readUInt32BE(158),
      maxLogTime:           buffer.readUInt32BE(162),
      firmwareAccesspoint:  buffer.readUInt32BE(166),
      firmwareSnackComputer:buffer.readUInt32BE(170),
      firmwarePT1000:       buffer.readUInt32BE(174),
      utcOffsetMinutes:     buffer.readInt16BE(178),
    };
  } catch {
    return null;
  }
}

/**
 * Parse the binary nodes.cnf configuration blob
 * Returned by GET /ap/nodes?uid={uid}
 *
 * Layout:
 *   0x00                    — separator byte
 *   nodeCount (2 bytes BE)  — number of nodes
 *   For each node: typeCode(1) + uid(4 bytes)
 *   0x01                    — separator byte
 *   For each node: typeCode(1) + uid(4) + dataLen(1) + configData(dataLen)
 *
 * NodeTypeCode in this binary: 1=FRICOM (39-byte config), 2=WPT (14-byte config)
 */
function parseNodesConfig(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 3) return [];
  const nodes = [];
  try {
    let offset = 0;
    if (buffer[offset] !== 0x00) return [];
    offset++;

    const nodeCount = buffer.readUInt16BE(offset);
    offset += 2;

    const refs = [];
    for (let i = 0; i < nodeCount; i++) {
      if (offset + 5 > buffer.length) break;
      const typeCode = buffer[offset++];
      const uid = buffer.slice(offset, offset + 4).toString('hex').toUpperCase();
      offset += 4;
      refs.push({ typeCode, uid });
    }

    if (offset < buffer.length && buffer[offset] === 0x01) offset++;

    for (const ref of refs) {
      if (offset + 6 > buffer.length) break;
      const typeCode = buffer[offset++];
      const uid = buffer.slice(offset, offset + 4).toString('hex').toUpperCase();
      offset += 4;
      const dataLen = buffer[offset++];
      const cfg = buffer.slice(offset, offset + dataLen);
      offset += dataLen;

      const node = { typeCode, uid, config: {} };

      if (typeCode === 1 && dataLen >= 39) {
        // FRICOM config (39 bytes)
        node.config = {
          tempLow:               cfg.readInt16BE(0) / 10,
          tempHigh:              cfg.readInt16BE(2) / 10,
          overtimeHours:         cfg.readUInt16BE(4),
          measurementIntervals:  cfg.readUInt16BE(32),
          communicationIntervals:cfg.readUInt32BE(34),
        };
      } else if (typeCode === 2 && dataLen >= 14) {
        // WPT config (14 bytes)
        node.config = {
          tempLow:               cfg.readInt16BE(0) / 10,
          tempHigh:              cfg.readInt16BE(2) / 10,
          tempAlarmDelaySecs:    cfg.readUInt16BE(4),
          measurementIntervals:  cfg.readUInt16BE(6),
          communicationIntervals:cfg.readUInt32BE(8),
        };
      }

      nodes.push(node);
    }
  } catch {
    // return partial results on parse error
  }
  return nodes;
}

/**
 * Build a single temperature log record
 *
 * Record layout:
 *   Byte 0:    0x4F ('O') — record prefix
 *   Bytes 1–4: Sitex timestamp (UInt32 Big-Endian)
 *   Bytes 5–8: Content length (UInt32 Big-Endian)
 *   Bytes 9+:  Content block
 *
 * Content block (temperature, 8 bytes):
 *   Bytes 0–3: NodeUID (4 bytes from 8-char hex string)
 *   Byte  4:   NodeTypeCode (1=WPT500, 2=WPT1000, 3=WPT2000 in log format)
 *   Byte  5:   Command 0x20 (TEMPERATURE)
 *   Bytes 6–7: Temperature in centidegrees (Int16 Big-Endian)
 *              e.g. 22.5°C → 225
 */
function buildTempRecord(nodeUIDHex, nodeTypeCode, temperatureCelsius, timestamp = new Date()) {
  // Node UID must be exactly 8 hex chars (4 bytes). Pad short UIDs; throw on long ones to catch config mistakes.
  const raw = nodeUIDHex || '00000000';
  if (raw.length > 8) throw new Error(`Node UID "${raw}" is ${raw.length} chars — must be exactly 8 hex chars (4 bytes)`);
  const uidHex = raw.padStart(8, '0');
  const nodeBytes = Buffer.from(uidHex, 'hex');
  const centidegrees = Math.round(temperatureCelsius * 10);
  const sitexTs = toSitexTimestamp(timestamp);

  const content = Buffer.alloc(8);
  nodeBytes.copy(content, 0);
  content.writeUInt8(nodeTypeCode & 0xff, 4);
  content.writeUInt8(0x20, 5);
  content.writeInt16BE(centidegrees, 6);

  const record = Buffer.alloc(9 + content.length);
  record.writeUInt8(0x4f, 0);                    // 'O'
  record.writeUInt32BE(sitexTs >>> 0, 1);
  record.writeUInt32BE(content.length >>> 0, 5);
  content.copy(record, 9);

  return record;
}

/**
 * Build a status/register record (command 0x30, statusType 0x01 = Event)
 * Sent once when a node first appears — identifies it to the system
 *
 * Content block (status event, ~13 bytes):
 *   Bytes 0–3: NodeUID
 *   Byte  4:   NodeTypeCode
 *   Byte  5:   Command 0x30
 *   Byte  6:   StatusType 0x01 (Event/register)
 *   Bytes 7–8: StatusFlags (0x0000)
 *   Byte  9:   Version (1)
 *   Bytes 10–11: Battery millivolts (3300 = 0x0CE4)
 *   Byte 12:   RSSI (-70 dBm = 0xBA)
 */
// statusFlags: 0x0001=PowerOn, 0x0002=PowerOff, 0x0004=TempLow, 0x0008=TempHigh
function buildRegisterRecord(nodeUIDHex, nodeTypeCode, timestamp = new Date(), statusFlags = 0x0001) {
  const raw = nodeUIDHex || '00000000';
  if (raw.length > 8) throw new Error(`Node UID "${raw}" is ${raw.length} chars — must be exactly 8 hex chars (4 bytes)`);
  const uidHex = raw.padStart(8, '0');
  const nodeBytes = Buffer.from(uidHex, 'hex');
  const sitexTs = toSitexTimestamp(timestamp);

  const content = Buffer.alloc(13);
  nodeBytes.copy(content, 0);
  content.writeUInt8(nodeTypeCode & 0xff, 4);
  content.writeUInt8(0x30, 5);
  content.writeUInt8(0x01, 6);                   // Event status type
  content.writeUInt16BE(statusFlags & 0xffff, 7);
  content.writeUInt8(1, 9);                      // Version 1
  content.writeUInt16BE(3300, 10);               // Battery 3300mV
  content.writeInt8(-70, 12);                    // RSSI -70 dBm

  const record = Buffer.alloc(9 + content.length);
  record.writeUInt8(0x4f, 0);
  record.writeUInt32BE(sitexTs >>> 0, 1);
  record.writeUInt32BE(content.length >>> 0, 5);
  content.copy(record, 9);

  return record;
}

/**
 * Build a complete binary log file from an array of reading objects.
 * readings = [{ nodeUID, nodeTypeCode, temperature, timestamp }]
 *
 * The file is a plain concatenation of records — no file header.
 */
function buildLogFile(readings, includeRegistration = false) {
  if (!readings || readings.length === 0) return Buffer.alloc(0);
  const records = [];

  if (includeRegistration) {
    const seen = new Set();
    for (const r of readings) {
      if (!seen.has(r.nodeUID)) {
        records.push(buildRegisterRecord(r.nodeUID, r.nodeTypeCode, r.timestamp || new Date()));
        seen.add(r.nodeUID);
      }
    }
  }

  for (const r of readings) {
    records.push(buildTempRecord(r.nodeUID, r.nodeTypeCode, r.temperature, r.timestamp || new Date()));
  }

  return Buffer.concat(records);
}

// Flag constants for convenience
const STATUS_FLAGS = { PowerOn: 0x0001, PowerOff: 0x0002, TempLow: 0x0004, TempHigh: 0x0008, SwitchOpen: 0x0010, SwitchClosed: 0x0020 };

module.exports = { parseApConfig, parseNodesConfig, buildLogFile, buildTempRecord, buildRegisterRecord, toSitexTimestamp, fromSitexTimestamp, STATUS_FLAGS };
