"use strict";
const Reports = (() => {
  const number = v => typeof v === "number" && Number.isFinite(v) && v >= 0;
  function normalize(data, name) {
    if (!data || typeof data !== "object") throw Error("Expected a report object.");
    const phases = [];
    function phase(label, attempted, ack, consume, failed, timeouts) {
      if (!Number.isInteger(attempted) || attempted < 0) throw Error("Invalid attempt count.");
      for (const stats of [ack, consume]) {
        if (stats != null && !["p50_ms","p95_ms","p99_ms","max_ms"].every(k => number(stats[k]))) {
          throw Error("Invalid latency summary.");
        }
      }
      phases.push({label, attempted, ack, consume, failed, timeouts});
    }
    if (data.topic === "bench.control.v1" && data.settings && String(data.version).startsWith("2.")) {
      for (const [key,label] of [["baseline","Baseline"],["loaded","Loaded"]]) {
        const p = data[key];
        if (p) phase(label,p.attempted,p.ack,p.send_to_consume,p.failed_including_timeouts,p.timeouts);
      }
      if (!phases.length && !data.error) throw Error("Missing measurement phases.");
    } else if (data.measured && data.mode === "sequential") {
      phase("Measured",data.measured.attempted,data.ack_latency,data.consumer_latency,null,null);
    } else if (data.kind !== "synthetic Kafka load") {
      throw Error("Expected a V2 test report, V1 probe summary, or V1 traffic report.");
    }
    const flow = data.synthetic_flow || (data.kind === "synthetic Kafka load" ? data : null);
    return {name, data, phases, flow};
  }
  function deadline(stats, limit) {
    if (!stats) return "No successful latency observations.";
    if (!number(limit) || limit === 0) return "Enter a positive deadline.";
    if (stats.max_ms <= limit) return "All observed successful samples met the deadline.";
    for (const p of [99,95,50]) {
      if (stats["p"+p+"_ms"] <= limit) return "At least "+p+"% of successful samples met the deadline. At least one exceeded it.";
    }
    return "The median exceeded the deadline, so at least half of successful samples exceeded it.";
  }
  return {normalize,deadline,number};
})();
if (typeof module !== "undefined") module.exports = Reports;
