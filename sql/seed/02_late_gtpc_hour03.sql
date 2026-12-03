-- Late-arriving GTP-C sessions for devices 5-6 (hour 2026-01-01 03:00). Used by the retry scenario.
INSERT INTO lab.gtpc_session
    (uuid, start_time, end_time, gtpc_latency_ms, gtpu_c2s_teid, gtpu_c2s_ip, gtpu_s2c_teid, gtpu_s2c_ip,
     apn, imsi, msisdn, imei, assigned_ip, mcc, mnc, tac, cell_id, gtp_version, bearer_id)
SELECT
    'sess-' || d,
    TIMESTAMP '2026-01-01 03:00:00', NULL, 5 + d,
    upper(lpad(to_hex(414330112 + d), 8, '0')), '62.169.89.' || (100 + d),
    upper(lpad(to_hex(185988352 + d), 8, '0')), '138.188.1.' || (100 + d),
    'iot.lab.apn',
    '44010000000000' || d,
    '8190000000' || d,
    '35000000000000' || d,
    '10.10.0.' || d,
    '440', '10', '1000' || d, '2000' || d,
    CASE WHEN d % 2 = 0 THEN 2 ELSE 1 END,
    5
FROM generate_series(5, 6) AS d
ON CONFLICT (uuid) DO NOTHING;
