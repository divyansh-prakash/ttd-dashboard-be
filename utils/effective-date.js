/**
 * utils/effective-date.js
 *
 * ctv_agg_data / ctv_stats only finish landing a given calendar day's data by
 * ~11:00 IST the following morning. Before that cutoff, anything defaulting
 * to "today"/"yesterday" must shift back one extra day, or it points at data
 * that hasn't fully arrived yet — the reader can't tell "empty" apart from
 * "not landed yet".
 *
 * Computed via fixed UTC+5:30 arithmetic (not Date's local-time getters) so
 * this is correct regardless of the host machine/process's own OS timezone.
 */

const IST_OFFSET_MS      = 5.5 * 60 * 60 * 1000;
const DATA_READY_HOUR_IST = 11;

function isPastDataReadyCutoff(now = new Date()) {
  const istHour = new Date(now.getTime() + IST_OFFSET_MS).getUTCHours();
  return istHour >= DATA_READY_HOUR_IST;
}

/** Extra days to subtract from "today" until the cutoff passes each day. */
function effectiveDayOffset(now = new Date()) {
  return isPastDataReadyCutoff(now) ? 0 : 1;
}

module.exports = { isPastDataReadyCutoff, effectiveDayOffset, DATA_READY_HOUR_IST };
