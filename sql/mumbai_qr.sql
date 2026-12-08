-- Mumbai offline QRs (flyers, stickers): scans, app installs / reinstalls / opens, serviceability
-- checks and passes, booking fees and confirmed bookings, per QR per IST day.
-- A Mumbai QR = a Branch campaign on channel OfflineMarketing whose name contains "mum", so new
-- per-zone QRs show up without a code change as long as they follow that naming.
-- Source: Snowflake copies of Branch (PROD_DB.BRANCH_API.EO_* for clicks/installs/opens,
-- BRANCH_EO_CUSTOM_EVENTS for in-app events). Credit = Branch last touch on the QR's link.
-- Time bounds compare TIMESTAMP_ISO as text (prunes partitions); no timestamp casts in WHERE.
WITH clk AS (
  SELECT LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN qr, TO_CHAR(CONVERT_TIMEZONE('Asia/Kolkata', TRY_TO_TIMESTAMP_TZ(TIMESTAMP_ISO)), 'YYYY-MM-DD') d, COUNT(*) scans
  FROM PROD_DB.BRANCH_API.EO_CLICK
  WHERE TIMESTAMP_ISO >= '{START_DATE}' AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CHANNEL = 'OfflineMarketing'
    AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN ILIKE '%mum%' GROUP BY 1, 2),
ins AS (
  SELECT LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN qr, TO_CHAR(CONVERT_TIMEZONE('Asia/Kolkata', TRY_TO_TIMESTAMP_TZ(TIMESTAMP_ISO)), 'YYYY-MM-DD') d, COUNT(*) app_installs
  FROM PROD_DB.BRANCH_API.EO_INSTALL
  WHERE TIMESTAMP_ISO >= '{START_DATE}' AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CHANNEL = 'OfflineMarketing'
    AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN ILIKE '%mum%' GROUP BY 1, 2),
rei AS (
  SELECT LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN qr, TO_CHAR(CONVERT_TIMEZONE('Asia/Kolkata', TRY_TO_TIMESTAMP_TZ(TIMESTAMP_ISO)), 'YYYY-MM-DD') d, COUNT(*) reinstalls
  FROM PROD_DB.BRANCH_API.EO_REINSTALL
  WHERE TIMESTAMP_ISO >= '{START_DATE}' AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CHANNEL = 'OfflineMarketing'
    AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN ILIKE '%mum%' GROUP BY 1, 2),
opn AS (
  SELECT LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN qr, TO_CHAR(CONVERT_TIMEZONE('Asia/Kolkata', TRY_TO_TIMESTAMP_TZ(TIMESTAMP_ISO)), 'YYYY-MM-DD') d, COUNT(*) app_opens
  FROM PROD_DB.BRANCH_API.EO_OPEN
  WHERE TIMESTAMP_ISO >= '{START_DATE}' AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CHANNEL = 'OfflineMarketing'
    AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN ILIKE '%mum%' GROUP BY 1, 2),
ev AS (   -- custom events: TIMESTAMP_ISO is IST text (+05:30), so its first 10 characters are the IST day
  SELECT LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN qr, LEFT(TIMESTAMP_ISO, 10) d,
    COUNT(DISTINCT IFF(NAME = 'checking_serviceablity_page_loaded_2610', USER_DATA_DEVELOPER_IDENTITY, NULL)) checked,
    COUNT(DISTINCT IFF(NAME = 'serviceable_page_loaded_2610', USER_DATA_DEVELOPER_IDENTITY, NULL)) check_passed,
    COUNT(DISTINCT IFF(NAME = 'booking_fee_captured_fe_2610', USER_DATA_DEVELOPER_IDENTITY, NULL)) booking_fee_paid,
    COUNT(DISTINCT IFF(NAME = 'booking_confirmed_fe_2610', USER_DATA_DEVELOPER_IDENTITY, NULL)) bookings_confirmed
  FROM PROD_DB.BRANCH_EO_CUSTOM_EVENTS.BRANCH_EO_CUSTOM_EVENTS
  WHERE TIMESTAMP_ISO >= '{START_DATE}' AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CHANNEL = 'OfflineMarketing'
    AND LAST_ATTRIBUTED_TOUCH_DATA_TILDE_CAMPAIGN ILIKE '%mum%' GROUP BY 1, 2),
fresh AS (SELECT MAX(TIMESTAMP_ISO) latest_click FROM PROD_DB.BRANCH_API.EO_CLICK   -- any campaign, last 3 days: how far Branch has landed
  WHERE TIMESTAMP_ISO >= TO_CHAR(DATEADD(day, -3, CURRENT_DATE()), 'YYYY-MM-DD')),
days AS (SELECT qr, d FROM clk UNION SELECT qr, d FROM ins UNION SELECT qr, d FROM rei UNION SELECT qr, d FROM opn UNION SELECT qr, d FROM ev),
f AS (
SELECT days.qr, days.d AS ist_date, COALESCE(scans,0) scans, COALESCE(app_installs,0) app_installs, COALESCE(reinstalls,0) reinstalls,
  COALESCE(app_opens,0) app_opens, COALESCE(checked,0) checked, COALESCE(check_passed,0) check_passed,
  COALESCE(booking_fee_paid,0) booking_fee_paid, COALESCE(bookings_confirmed,0) bookings_confirmed
FROM days LEFT JOIN clk USING (qr, d) LEFT JOIN ins USING (qr, d) LEFT JOIN rei USING (qr, d) LEFT JOIN opn USING (qr, d) LEFT JOIN ev USING (qr, d))
-- fresh drives the join so the freshness stamp comes back even on a day with no QR activity
SELECT f.*, fresh.latest_click FROM fresh LEFT JOIN f ON TRUE
ORDER BY f.qr, f.ist_date
